import pathlib,subprocess,socket,time,json,re,xml.etree.ElementTree as ET,sys,argparse,os
sys.stdout.reconfigure(encoding='utf8')
parser=argparse.ArgumentParser(description='Isolated Redis compatibility matrix; requires Docker, Java and compiled test classes.')
parser.add_argument('--output', type=pathlib.Path)
parser.add_argument('--java', default=str(pathlib.Path(os.environ['JAVA_HOME'])/'bin/java') if 'JAVA_HOME' in os.environ else 'java')
cli=parser.parse_args()
REPO=pathlib.Path(__file__).resolve().parents[3]
OUT=cli.output or REPO/'target/redis-guarded-matrix';OUT.mkdir(parents=True,exist_ok=True)
owned=[];report=[]
def docker(*args):
    return subprocess.check_output(['docker',*args],stderr=subprocess.STDOUT).decode().strip()
def start(image,*options,command=None):
    cid=docker('run','--rm','-d','--label','codex.task=sip-review-redis',*options,image,*(command or []));owned.append(cid);return cid
class RedisError(Exception):pass
class Redis:
    def __init__(self,port): self.s=socket.create_connection(('127.0.0.1',port),3);self.s.settimeout(15);self.f=self.s.makefile('rb')
    def close(self): self.f.close();self.s.close()
    def cmd(self,*args):
        parts=[str(x).encode() if not isinstance(x,bytes) else x for x in args]
        self.s.sendall(b'*'+str(len(parts)).encode()+b'\r\n'+b''.join(b'$'+str(len(x)).encode()+b'\r\n'+x+b'\r\n' for x in parts));return self.read()
    def read(self):
        line=self.f.readline();t=line[:1];v=line[1:-2]
        if not line:raise ConnectionError('Redis closed the connection')
        if t==b'-': raise RedisError(v.decode())
        if t==b'+':return v.decode()
        if t==b':':return int(v)
        if t==b'$':
            n=int(v)
            if n<0:return None
            data=self.f.read(n);self.f.read(2);return data.decode()
        if t==b'*':return [self.read() for _ in range(int(v))]
        raise RuntimeError(line)
def connect(port):
    for _ in range(40):
        r=None
        try:
            r=Redis(port);r.cmd('PING');return r
        except (OSError,RedisError):
            if r:r.close()
            time.sleep(.25)
    raise RuntimeError('Redis not ready')
def port(cid,internal=6379):return int(docker('port',cid,str(internal)+'/tcp').rsplit(':',1)[1])
def script(source):
    text=source.split('ByteBuffer GUARDED_UPDATE =',1)[1].split(').getBytes',1)[0]
    return ''.join(json.loads(s) for s in re.findall(r'"(?:[^"\\]|\\.)*"',text))
current=script((REPO/'src/main/java/org/jetlinks/supports/cluster/redis/RedisClusterCache.java').read_text(encoding='utf8'))
old=current.replace('redis.replicate_commands(); ', '')
def java_test(label,portnum,cluster=False):
    xml=ET.parse(REPO/'target/surefire-reports/TEST-org.jetlinks.supports.device.session.ConditionalDeviceSessionTest.xml')
    props={p.get('name'):p.get('value') for p in xml.findall('properties/property')}
    cp=props.get('surefire.test.class.path') or props['java.class.path']
    args=['-Xmx384m','-XX:ActiveProcessorCount=4','-Dguarded.redis.integration=true',f'-Dguarded.redis.port={portnum}',f'-Dguarded.redis.cluster={str(cluster).lower()}',
          '-cp','"'+cp.replace('\\','/')+'"','org.junit.runner.JUnitCore','org.jetlinks.supports.cluster.redis.RedisGuardedUpdateTest']
    arg=OUT/(label+'.args');arg.write_text('\n'.join(args),encoding='utf8')
    run=subprocess.run([cli.java,'@'+str(arg)],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=90)
    (OUT/(label+'.log')).write_bytes(run.stdout)
    assert run.returncode==0,(label,run.stdout.decode(errors='replace')[-1800:])
    return {'label':label,'tests':2,'passed':True}
def cas(r,body,key,oldvalue,newvalue,deadline=0):
    return r.cmd('EVAL',body,1,key,deadline,0,1,'owner','0' if oldvalue is None else '1',oldvalue or '', 'owner','1',newvalue)
try:
    for image in ['redis:4.0','redis:5.0.4','redis:6.0','redis:6.2.0','redis:7.4','redis:latest']:
        cid=start(image,'-p','127.0.0.1::6379',command=['redis-server','--appendonly','yes']);p=port(cid);r=connect(p)
        version=re.search(r'redis_version:([^\r\n]+)',r.cmd('INFO','server')).group(1)
        baseline=None
        if image=='redis:4.0':
            try:baseline=cas(r,old,'baseline',None,'old',int(time.time()*1000)+60000)
            except RedisError as e:baseline=str(e)
            assert isinstance(baseline,str) and 'Write commands not allowed' in baseline,baseline
        assert cas(r,current,'direct',None,'a',int(time.time()*1000)+60000)==1
        result=java_test('standalone-'+version,p);result.update(version=version,baseline=baseline)
        report.append(result);r.close();docker('rm','-f',cid);owned.remove(cid)
        print(json.dumps(result),flush=True)
    # One container shares localhost networking for six Redis nodes; host ports match advertised ports.
    ports=list(range(17320,17326))
    for p in ports+[x+10000 for x in ports]:
        s=socket.socket();s.bind(('127.0.0.1',p));s.close()
    options=[]
    for p in ports+[x+10000 for x in ports]:options+=['-p',f'127.0.0.1:{p}:{p}']
    cmd='; '.join(f'mkdir -p /tmp/n{p}; redis-server --port {p} --bind 0.0.0.0 --protected-mode no --cluster-enabled yes --cluster-config-file /tmp/n{p}/nodes.conf --dir /tmp/n{p} --cluster-announce-ip 127.0.0.1 --cluster-announce-port {p} --cluster-announce-bus-port {p+10000} --daemonize yes' for p in ports)+'; tail -f /dev/null'
    cid=start('redis:7.4',*options,command=['sh','-c',cmd]);connect(ports[0]).close()
    docker('exec',cid,'redis-cli','--cluster','create',*[f'127.0.0.1:{p}' for p in ports],'--cluster-replicas','1','--cluster-yes')
    for _ in range(40):
        if 'cluster_state:ok' in docker('exec',cid,'redis-cli','-p',str(ports[0]),'cluster','info'):break
        time.sleep(.25)
    assert 'cluster_state:ok' in docker('exec',cid,'redis-cli','-p',str(ports[0]),'cluster','info')
    result=java_test('cluster-7.4',ports[0],True);result.update(topology='3 masters + 3 replicas');report.append(result);print(json.dumps(result),flush=True)
    # Controlled failover of one master with a confirmed replica; the client still has the old seed.
    before=docker('exec',cid,'redis-cli','-p',str(ports[0]),'cluster','nodes')
    replica=next(line.split() for line in before.splitlines() if 'slave' in line.split()[2] or 'replica' in line.split()[2])
    rp=int(replica[1].split('@')[0].rsplit(':',1)[1]);oldmaster=replica[3]
    docker('exec',cid,'redis-cli','-p',str(rp),'cluster','failover')
    for _ in range(80):
        if 'myself,master' in docker('exec',cid,'redis-cli','-p',str(rp),'cluster','nodes'):break
        time.sleep(.25)
    assert 'myself,master' in docker('exec',cid,'redis-cli','-p',str(rp),'cluster','nodes')
    result=java_test('cluster-after-failover',ports[0],True);report.append(result);print(json.dumps(result),flush=True)
    docker('rm','-f',cid);owned.remove(cid)
    # Replica receives exact effects of TIME-dependent writes, then promotion keeps the fence.
    master=start('redis:4.0','-p','127.0.0.1::6379');m=connect(port(master))
    replica=start('redis:4.0','--network','container:'+master,command=['redis-server','--port','6380','--slaveof','127.0.0.1','6379'])
    for _ in range(80):
        if 'master_link_status:up' in docker('exec',replica,'redis-cli','-p','6380','info','replication'):break
        time.sleep(.25)
    assert cas(m,current,'replicated',None,'a',int(time.time()*1000)+60000)==1
    assert m.cmd('WAIT',1,5000)==1
    assert docker('exec',replica,'redis-cli','-p','6380','hget','replicated','owner')=='a'
    docker('exec',replica,'redis-cli','-p','6380','slaveof','no','one')
    value=docker('exec',replica,'redis-cli','-p','6380','eval',current,'1','replicated','0','0','1','owner','1','a','owner','1','b')
    assert value=='1',value
    result={'label':'redis4-effect-replication-and-promotion','passed':True};report.append(result);print(json.dumps(result),flush=True)
    # Demonstrate the durability limit: writes acknowledged while replicas are disconnected can be lost.
    docker('exec',replica,'redis-cli','-p','6380','slaveof','127.0.0.1','6379')
    for _ in range(80):
        if 'master_link_status:up' in docker('exec',replica,'redis-cli','-p','6380','info','replication'):break
        time.sleep(.25)
    assert cas(m,current,'loss-demo',None,'old',int(time.time()*1000)+60000)==1
    assert m.cmd('WAIT',1,5000)==1
    docker('exec',replica,'redis-cli','-p','6380','slaveof','no','one')
    assert cas(m,current,'loss-demo','old','new',int(time.time()*1000)+60000)==1
    assert docker('exec',replica,'redis-cli','-p','6380','hget','loss-demo','owner')=='old'
    result={'label':'async-replication-loss-counterexample','observed':'primary acknowledged new, disconnected promoted replica retains old','limitationConfirmed':True};report.append(result);print(json.dumps(result),flush=True)
finally:
    (OUT/'results.json').write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf8')
    for cid in owned:
        subprocess.run(['docker','rm','-f',cid],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
