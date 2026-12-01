"""Generate per-run Compose and Hadoop configuration without external Python packages."""
from pathlib import Path
import json
import xml.etree.ElementTree as ET

BASE = Path(__file__).resolve().parent
IMAGE = "local/hdfs-ozone-benchmark:3.4.2-2.0.0"
OZONE = "apache/ozone:2.0.0"


def generate(out, system):
    out = out.resolve()
    conf = out / "config"
    conf.mkdir()
    ozone = system == "ozone"
    uri = "ofs://om:9862" if ozone else "hdfs://nn:8020"
    base = uri + "/benchvol/benchbucket"
    configs = {
        "core": {"fs.defaultFS": uri, "fs.ofs.impl": "org.apache.hadoop.fs.ozone.RootedOzoneFileSystem",
                 "fs.AbstractFileSystem.ofs.impl": "org.apache.hadoop.fs.ozone.RootedOzFs",
                 "fs.trash.interval": 0, "hadoop.tmp.dir": "/tmp/hadoop-work"},
        "hdfs": {"dfs.replication": 3, "dfs.namenode.name.dir": "/state/name",
                 "dfs.datanode.data.dir": "/state/data", "dfs.permissions.enabled": "false",
                 "dfs.client.read.shortcircuit": "false"},
        "ozone": {"ozone.scm.names": "scm", "ozone.om.address": "om:9862",
                  "ozone.scm.block.client.address": "scm:9863", "ozone.scm.client.address": "scm:9860",
                  "ozone.metadata.dirs": "/state/meta", "hdds.datanode.dir": "/state/data",
                  "ozone.administrators": "*", "ozone.acl.enabled": "false",
                  "ozone.replication.type": "RATIS", "ozone.replication": 3,
                  "ozone.scm.datanode.ratis.volume.free-space.min": "128MB",
                  "hdds.datanode.dir.du.reserved": "/state/data:256MB"},
        "yarn": {"yarn.resourcemanager.hostname": "rm", "yarn.nodemanager.aux-services": "mapreduce_shuffle",
                 "yarn.nodemanager.resource.memory-mb": 9216, "yarn.nodemanager.resource.cpu-vcores": 10,
                 "yarn.scheduler.minimum-allocation-mb": 256, "yarn.scheduler.maximum-allocation-mb": 9216,
                 "yarn.nodemanager.disk-health-checker.max-disk-utilization-per-disk-percentage": 98.0,
                 "yarn.nodemanager.disk-health-checker.min-free-space-per-disk-mb": 1024,
                 "yarn.nodemanager.vmem-check-enabled": "false",
                 "yarn.nodemanager.env-whitelist": "JAVA_HOME,HADOOP_HOME,HADOOP_COMMON_HOME,HADOOP_HDFS_HOME,HADOOP_CONF_DIR,HADOOP_YARN_HOME,HADOOP_MAPRED_HOME,PATH,LANG"},
        "mapred": {"mapreduce.framework.name": "yarn", "mapreduce.map.memory.mb": 768,
                   "mapreduce.reduce.memory.mb": 768, "yarn.app.mapreduce.am.resource.mb": 1024,
                   "mapreduce.map.java.opts": "-Xmx480m", "mapreduce.reduce.java.opts": "-Xmx480m",
                   "mapreduce.map.speculative": "false", "mapreduce.reduce.speculative": "false",
                   "mapreduce.map.maxattempts": 1, "mapreduce.reduce.maxattempts": 1,
                   "mapreduce.application.classpath": "/opt/hadoop/share/hadoop/mapreduce/*,/opt/hadoop/share/hadoop/mapreduce/lib/*",
                   "yarn.app.mapreduce.am.staging-dir": base+"/staging",
                   "mapreduce.jobhistory.done-dir": base+"/history/done",
                   "mapreduce.jobhistory.intermediate-done-dir": base+"/history/intermediate",
                   "mapreduce.jobhistory.address": "history:10020"}
    }
    for name, props in configs.items():
        root = ET.Element("configuration")
        for key, val in props.items():
            prop = ET.SubElement(root, "property")
            ET.SubElement(prop, "name").text = key
            ET.SubElement(prop, "value").text = str(val)
        ET.ElementTree(root).write(conf / (name+"-site.xml"))
    services, volumes = {}, {}
    def add(name, cmd, cpu, memory, oz=False):
        directory = "/opt/hadoop"
        services[name] = dict(image=OZONE if oz else IMAGE, hostname=name, profiles=[system],
            entrypoint=["/bin/bash","-ec"], command=[cmd], cpus=cpu, mem_limit=memory,
            user="0:0", environment={"OZONE_CONF_DIR":"/opt/hadoop/etc/hadoop","HADOOP_CONF_DIR":"/opt/hadoop/etc/hadoop","HADOOP_MAPRED_HOME": "/opt/hadoop", "HADOOP_HEAPSIZE_MAX":"640",
                                     "OZONE_OPTS":"-Xmx768m", "HADOOP_USER_NAME":"root"},
            volumes=[f"{conf}/{k}-site.xml:{directory}/etc/hadoop/{k}-site.xml:ro" for k in configs]
                     +[name+":/state"] + ([str(out)+":/results"] if name=="client" else []))
        volumes[name]={}
    if ozone:
        add("scm","ozone scm --init && exec ozone scm",1,"2g",True)
        add("om","until ozone om --init; do sleep 3; done; exec ozone om",1,"2g",True)
    else:
        add("nn","hdfs namenode -format -nonInteractive && exec hdfs namenode",2,"4g")
    for i in range(3):
        add("dn"+str(i+1), "exec ozone datanode" if ozone else "exec hdfs datanode",1,"2g",ozone)
    add("client","exec sleep infinity",1,"1500m")
    add("rm","exec yarn resourcemanager",0.5,"1g")
    add("nm","exec yarn nodemanager",3,"10g")
    add("history","exec mapred historyserver",0.5,"1g")
    # YARN work directories must be writable/executable by its container executor.
    configs_path=out/"compose.json"
    configs_path.write_text(json.dumps(dict(services=services,volumes=volumes,
        networks={"default":{"internal":True}}),indent=2))
    return base
