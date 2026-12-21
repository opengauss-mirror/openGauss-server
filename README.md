![openGauss Logo](doc/openGauss-logo.png)

[English](./README.en.md) | 简体中文

- [什么是openGauss](#什么是openGauss)
- [安装](#安装)
  - [创建配置文件](#创建配置文件)
  - [初始化安装环境](#初始化安装环境)
  - [执行安装](#执行安装)
  - [卸载openGauss](#卸载opengauss)
    - [**执行卸载**](#执行卸载)
    - [**一键式环境清理**](#一键式环境清理)
- [编译](#编译)
  - [概述](#概述)
  - [操作系统和软件依赖要求](#操作系统和软件依赖要求)
  - [下载openGauss](#下载opengauss)
  - [编译第三方软件](#编译第三方软件)
  - [代码编译](#代码编译)
      - [使用build.sh编译代码](#使用buildsh编译代码)
      - [使用命令编译代码](#使用命令编译代码)
  - [编译安装包](#编译安装包)
  - [运行Fastcheck](#运行fastcheck)
- [快速入门](#快速入门)
- [文档](#文档)
- [社区](#社区)
  - [治理](#治理)
  - [交流](#交流)
- [贡献](#贡献)
- [发行说明](#发行说明)
- [许可证](#许可证)

## 什么是openGauss

openGauss是一款开源的关系型数据库管理系统，它具有多核高性能、全链路安全性、智能运维等企业级特性。
openGauss凝聚了华为在数据库领域多年的内核经验，在架构、事务、存储引擎、优化器及ARM架构上进行了适配与优化。作为一个开源数据库，期望与广泛的开发者共同构建一个多元化技术的开源数据库社区。

<img src="doc/openGauss-architecture.png" alt="openGauss架构" width="600"/>

**高性能**

openGauss突破了多核CPU的瓶颈，实现两路鲲鹏128核150万tpmC，内存优化表（MOT）引擎达350万tpmC。

**数据分区**

内部线程共享的关键数据结构进行数据分区，减少加锁访问冲突。比如CLOG就采用分区优化，解决ClogControlLock锁瓶颈。

**NUMA化内核数据结构**

关键数据结构NUMA化分配，减少跨CPU访问。比如全局PGPROC数组按照NUMA Node的数目分为多份，分别在对应NUMA Node上申请内存。解决ProcArrayLock锁瓶颈。

**绑核优化**

把网络中断绑核和后台业务线程绑核区分开，避免运行线程在核间迁移造成的性能不稳定。

**ARM指令优化**

结合ARM平台的原子操作lse进行优化，实现关键互斥变量原子高效操作。

**SQL BY PASS**

通过SQL BY PASS优化SQL执行流程，简化CPU执行开销。

**高可靠**

正常业务负载情况下，RTO小于10秒，降低节点故障导致的业务不可用时间。

**并行恢复**

主机日志传输到备机时，备机日志落盘的同时，发送给重做恢复分发线程，分发线程根据日志类型和日志操作的数据页发给多个并行恢复线程进行日志重做，保证备机的重做速度跟上主机日志的产生速度。这样备机实时处于ready状态，从而实现瞬间故障切换。

**MOT引擎（Beta发布）**

内存优化表（MOT）存储引擎是一个专为多核大内存优化的存储引擎，具有极高的联机事务处理（OLTP）性能和资源利用率。MOT的数据和索引完全存储在内存中，通过NUMA感知执行，算法消除闩锁争用以及查询JIT本地编译，提供低时延数据访问及高效事务执行。更多请参考[MOT引擎文档](https://opengauss.org/zh/docs/2.0.0/docs/Developerguide/%E5%86%85%E5%AD%98%E8%A1%A8%E7%89%B9%E6%80%A7.html)。

**安全**

openGauss支持账号管理，账号认证，口令复杂度检查，账号锁定，权限管理和校验，传输加密，操作
审计等全方位的数据库安全能力，保护业务满足安全要求。

**易运维**

openGauss将AI算法集成到数据库中，减少数据库维护的负担。

- **SQL预测**

openGauss根据收集的历史性能数据进行编码和基于深度学习的训练及预测，支持SQL执行时间预测。

- **SQL诊断器**

openGauss支持SQL执行语句的诊断器，提前发现慢查询。

- **参数自动调整**

openGauss通过机器学习方法自动调整数据库参数，提高调参效率，降低正确调参成本。

## docker 安装

> 前提：aarch64 机器，Docker ≥ 18.09.0，Docker 数据目录所在磁盘预留 ≥ 30G，并严格遵守以下 7 步指令操作。

1.  清理旧容器与旧镜像
    ```bash
    docker rm -f og-server 2>/dev/null; docker rmi -f og-dolphin-env:202609 2>/dev/null; echo CLEAN_DONE
    ```

2.  docker 下载并导入预置环境镜像
    ```bash
    wget -qO- https://download-opengauss.osinfra.cn/archive_test/tools/og-dolphin-env-202609.tar.gz | docker load
    ```

3.  启动容器
    ```bash
    docker run -d --name og-server --network host --user omm -e REPO=server og-dolphin-env:202609 sleep infinity
    ```

4. 获取代码及三方库
    ```bash
    docker exec og-server /opt/prepare.sh
    ```

5. 代码编译
    ```bash
    docker exec og-server /opt/build.sh
    ```

6. 执行 UT 测试
    ```bash
    docker exec -e PART=S -e PORT=38000 og-server /opt/makecheck.sh
    ```

7. 冒烟测试
    ```bash
    docker exec -e PORT=5432 og-server /opt/smoke-server.sh
    ```

>基础操作：
>
>重新初始化并启动(删旧数据!): docker exec -e PORT=5432 og-server /opt/initdb.sh
> 
>启动实例: docker exec og-server /opt/initdb.sh start
> 
>停止实例: docker exec og-server /opt/initdb.sh stop
> 
>直连数据库调试(默认进 postgres): docker exec -e PORT=5432 -it og-server /opt/gsql.sh

## 源码安装

### 创建配置文件

在安装openGauss之前，需要创建clusterconfig.xml配置文件。XML文件包含部署openGauss的服务器信息、安装路径、IP地址以及端口号等。用于告知openGauss如何部署。用户需根据不同场配置对应的XML文件。

下面以一主一备的部署方案为例，说明如何创建XML配置文件。
以下value取值信息仅为示例，可自行替换。每行信息均有注释进行说明。

```
<?xml version="1.0" encoding="UTF-8"?>
<ROOT>
    <!-- openGauss整体信息 -->
    <CLUSTER>
    <!-- 数据库名称 -->
        <PARAM name="clusterName" value="dbCluster" />
    <!-- 数据库节点名称(hostname) -->
        <PARAM name="nodeNames" value="node1,node2" />
    <!-- 节点IP，与nodeNames一一对应 -->
        <PARAM name="backIp1s" value="192.168.0.11,192.168.0.12"/>
    <!-- 数据库安装目录-->
        <PARAM name="gaussdbAppPath" value="/opt/huawei/install/app" />
    <!-- 日志目录-->
        <PARAM name="gaussdbLogPath" value="/var/log/omm" />
    <!-- 临时文件目录-->
        <PARAM name="tmpMppdbPath" value="/opt/huawei/tmp"/>
    <!--数据库工具目录-->
        <PARAM name="gaussdbToolPath" value="/opt/huawei/install/om" />
    <!--数据库core文件目录-->
        <PARAM name="corePath" value="/opt/huawei/corefile"/>
    <!-- openGauss类型，此处示例为单机类型，“single-inst”表示单机一主多备部署形态-->
        <PARAM name="clusterType" value="single-inst"/>
    </CLUSTER>
    <!-- 每台服务器上的节点部署信息 -->
    <DEVICELIST>
        <!-- node1上的节点部署信息 -->
        <DEVICE sn="1000001">
        <!-- node1的hostname -->
            <PARAM name="name" value="node1"/>
        <!-- node1所在的AZ及AZ优先级 -->
            <PARAM name="azName" value="AZ1"/>
            <PARAM name="azPriority" value="1"/>
        <!-- 如果服务器只有一个网卡可用，将backIP1和sshIP1配置成同一个IP -->
            <PARAM name="backIp1" value="192.168.0.11"/>
            <PARAM name="sshIp1" value="192.168.0.11"/>
            
	    <!--dbnode-->
	    	<PARAM name="dataNum" value="1"/>
	    <!--DBnode端口号-->
	    	<PARAM name="dataPortBase" value="26000"/>
	    <!--DBnode主节点上数据目录，及备机数据目录-->
	    	<PARAM name="dataNode1" value="/opt/huawei/install/data/db1,node2,/opt/huawei/install/data/db1"/>
	    <!--DBnode节点上设定同步模式的节点数-->
	    	<PARAM name="dataNode1_syncNum" value="0"/>
        </DEVICE>

        <!-- node2上的节点部署信息，其中“name”的值配置为主机名称（hostname） -->
        <DEVICE sn="1000002">
            <PARAM name="name" value="node2"/>
            <PARAM name="azName" value="AZ1"/>
            <PARAM name="azPriority" value="1"/>
            <!-- 如果服务器只有一个网卡可用，将backIP1和sshIP1配置成同一个IP -->
            <PARAM name="backIp1" value="192.168.0.12"/>
            <PARAM name="sshIp1" value="192.168.0.12"/>
	</DEVICE>
    </DEVICELIST>
</ROOT>
```

### 初始化安装环境

创建完openGauss配置文件后，在执行安装前，为了后续能以最小权限进行安装及openGauss管理操作，保证系统安全性，需要运行安装前置脚本gs_preinstall准备好安装用户及环境。

安装前置脚本gs_preinstall可以协助用户自动完成如下的安装环境准备工作：

- 自动设置Linux内核参数以达到提高服务器负载能力的目的。这些参数直接影响数据库系统的运行状态，请仅在确认必要时调整。
- 自动将openGauss配置文件、安装包拷贝到openGauss主机的相同目录下。
- openGauss安装用户、用户组不存在时，自动创建安装用户以及用户组。
- 读取openGauss配置文件中的目录信息并创建，将目录权限授予安装用户。

**注意事项**

- 用户需要检查上层目录权限，保证安装用户对安装包和配置文件目录读写执行的权限。
- xml文件中各主机的名称与IP映射配置正确。
- 只能使用root用户执行gs_preinstall命令。

**操作步骤**

1. 以root用户登录待安装openGauss的任意主机，并按规划创建存放安装包的目录。

    ```shell
    mkdir -p /opt/software/openGauss
    chmod 755 -R /opt/software
    ```

   > **说明** 
   >
   > - 不建议把安装包的存放目录规划到openGauss用户的家目录或其子目录下，可能导致权限问题。
   > - openGauss用户须具有/opt/software/openGauss目录的读写权限。

2. 将安装包“openGauss-x.x.x-openEULER-64bit.tar.gz”和配置文件“clusterconfig.xml”都上传至上一步所创建的目录中。

3. 在安装包所在的目录下，解压安装包openGauss-x.x.x-openEULER-64bit.tar.gz。安装包解压后，在/opt/software/openGauss目录下自动生成script目录。在script目录下生成gs_preinstall等OM工具脚本。

    ```shell
    cd /opt/software/openGauss
    tar -zxvf openGauss-x.x.x-openEULER-64bit.tar.gz
    ```

4. 进入工具脚本目录。

    ```shell
    cd /opt/software/openGauss/script
    ```

5. 如果是openEuler的操作系统，执行如下命令打开performance.sh文件，用#注释sysctl -w vm.min_free_kbytes=112640 &> /dev/null，键入“ESC”键进入指令模式，执行 **:wq**保存并退出修改。

    ```shell
    vi /etc/profile.d/performance.sh
    ```

6. 为确保openssl版本正确，执行预安装前请加载安装包中lib库。执行命令如下，其中 *{packagePath}* 为用户安装包放置的路径，本示例中为/opt/software/openGauss。

    ```shell
    export LD_LIBRARY_PATH={packagePath}/script/gspylib/clib:$LD_LIBRARY_PATH
    ```

7. 为确保成功安装，检查 hostname 与 /etc/hostname 是否一致。预安装过程中，会对hostname进行检查。

8. 使用gs_preinstall准备好安装环境。若为共用环境需加入--sep-env-file=ENVFILE参数分离环境变量，避免与其他用户相互影响，ENVFILE为用户自行指定的环境变量分离文件的路径。

   执行如下命令，即采用交互模式执行前置，并在执行过程中自动创建root用户互信和openGauss用户互信：

    ```shell
    ./gs_preinstall -U omm -G dbgrp -X /opt/software/openGauss/clusterconfig.xml
    ```

   omm为数据库管理员用户（即运行openGauss的操作系统用户）,dbgrp为运行openGauss的操作系统用户的组名，/opt/software/ openGauss/clusterconfig.xml为openGauss的配置文件路径。执行过程中需要根据提示选择建立互信，并输入root或openGauss用户的密码。

### 执行安装

执行前置脚本准备好openGauss安装环境之后，按照启动安装过程部署openGauss。

**前提条件**

- 已成功执行前置脚本gs_preinstall。
- 所有服务器操作系统和网络均正常运行。
- 用户需确保各个主机上的locale保持一致。

**操作步骤**

1. （可选）检查安装包和openGauss配置文件在规划路径下是否已存在，如果没有，重新执行预安装，确保预安装成功，再执行以下步骤。

2. 登录到openGauss的主机，并切换到omm用户。

    ```shell
    su - omm
    ```

   > **说明** 
   >
   > - omm为gs_preinstall脚本中-U参数指定的用户。
   > - 以上述omm用户执行gs_install脚本。否则会报执行错误。

3. 使用gs_install安装openGauss。若为环境变量分离的模式安装的集群需要source环境变量分离文件ENVFILE。

    ```shell
    gs_install -X /opt/software/openGauss/clusterconfig.xml
    ```

    /opt/software/openGauss/clusterconfig.xml为openGauss配置文件的路径。在执行过程中，用户需根据提示输入数据库的密码，密码具有一定的复杂度，为保证用户正常使用该数据库，请记住输入的数据库密码。

    密码复杂度要求：

    - 长度至少8个字符。	
    - 不能和用户名、当前密码（ALTER）、当前密码的倒序相同。
    - 以下至少包含三类：大写字母（A - Z）、小写字母（a - z）、数字（0 - 9）、其他字符（仅限~!@#$%^&*()-_=+\|[{}];:,<.>/?）。

4. 安装执行成功之后，omm用户的互信需要保留，root用户互信可以删除。删除root用户互信，即从 `/root/.ssh/authorized_keys` 里面删除新增各个节点的相关公钥信息。

    ```shell
    sed -i '/root@<各个节点名称>/d' /root/.ssh/authorized_keys 
    ```

### 卸载openGauss

卸载openGauss的过程包括卸载openGauss和清理openGauss服务器环境。

#### **执行卸载**

openGauss提供了卸载脚本，帮助用户卸载openGauss。

**操作步骤**

1. 以操作系统用户omm登录数据库主节点。

2. 使用gs_uninstall卸载openGauss。

    ```shell
    gs_uninstall --delete-data
    ```

   或者在openGauss中每个节点执行本地卸载。

    ```shell
    gs_uninstall --delete-data -L
    ```

#### **一键式环境清理**

在openGauss卸载完成后，如果不需要在环境上重新部署openGauss，可以运行脚本gs_postuninstall对openGauss服务器上环境信息做清理。openGauss环境清理是对环境准备脚本gs_preinstall所做设置的清理。
**前提条件**

- openGauss卸载执行成功。
- root用户互信可用。
- 只能使用root用户执行gs_postuninstall命令。

**操作步骤**

1. 以root用户登录openGauss服务器。

2. 查看互信是否建成功，可以互相执行**ssh 主机名**。输入exit退出。

   ```shell
   plat1:~ # ssh plat2 
   Last login: Tue Jan  5 10:28:18 2016 from plat1 
   plat2:~ # exit 
   logout 
   Connection to plat2 closed. 
   plat1:~ #
   ```

3. 进入script路径下。

   ```shell
   cd /opt/software/openGauss/script
   ```

4. 使用gs_postuninstall进行清理。若为环境变量分离的模式安装的集群需要source环境变量分离文件ENVFILE。

    ```shell
    ./gs_postuninstall -U omm -X /opt/software/openGauss/clusterconfig.xml --delete-user --delete-group
    ```

    或者在openGauss中每个节点执行本地后置清理。

    ```shell
    ./gs_postuninstall -U omm -X /opt/software/openGauss/clusterconfig.xml --delete-user --delete-group -L
    ```

    omm为运行openGauss的操作系统用户名，/opt/software/openGauss/clusterconfig.xml为openGauss配置文件路径。

5. 删除各openGauss数据库节点root用户互信。

## 编译

### 概述

编译openGauss需要openGauss-server和binarylibs两个组件。

- openGauss-server：openGauss的主要代码。可以从开源社区获取。

- binarylibs：openGauss依赖的第三方开源软件，你可以直接编译openGauss-third_party代码获取，也可以从开源社区下载已经编译好的并上传的一个副本。

对于数据库、三方库、GCC的编译以及常见问题，参照博客[openGauss数据库编译指导](https://opengauss.org/zh/blogs/blogs.html?post/xingchen/opengauss_compile/)

在编译openGauss之前，请检查操作系统和软件依赖要求。

openGauss可以通过一键式shell工具build.sh进行编译，也可以通过命令进行编译。安装包由build.sh生成。

### 操作系统和软件依赖要求

openGauss支持以下操作系统：

- CentOS 7.6（x86架构）

- openEuler-20.03-LTS（aarch64架构）

- openEuler-20.03-LTS（x86_64架构）

- openEuler-22.03-LTS（aarch64架构）

- openEuler-22.03-LTS（x86_64架构）

- openEuler-24.03-LTS（aarch64架构）

- openEuler-24.03-LTS（x86_64架构）

PS：在openEuler-24.03上编译openGauss 建议使用cmake版本为3.19

PS：使用升级三方件包（gcc14.3、openssl 3.x）编译时无需单独安装 cmake 与 JDK：包内 buildtools/ 已内置 cmake 3.28 与 JDK，执行包根目录 `setup-build-env.sh` 后环境自动指向包内工具链。

适配其他系统，参照博客[openGauss数据库编译指导](https://opengauss.org/zh/blogs/blogs.html?post/xingchen/opengauss_compile/)

以下表格列举了编译openGauss的软件要求。

建议使用从列出的操作系统安装盘或安装源中获取的以下依赖软件的默认安装包进行安装。如果不存在以下软件，请参考推荐的软件版本。

软件依赖要求如下：

| 软件            | 推荐版本            |
| ------------- | --------------- |
| libaio-devel  | 0.3.109-13      |
| flex          | 2.5.31及以上版本     |
| bison         | 2.7-4           |
| ncurses-devel | 5.9-13.20130511 |
| glibc-devel   | 2.17-111        |
| patch         | 2.7.1-10        |
| lsb_release   | 4.1             |
| readline-devel| 7.0-13          |
| libedit-devel| 3.0-3.1        |
| libxml2-devel| 2.9.1-2.11.5       |
| lz4-devel| 1.8.3-1.9.4      |
| numactl-devel| 2.0.12-2.0.16      |
| unixODBC-devel| 2.3.1-2.3.9      |
| java-1.8.0-openjdk-devel| 1.8     |
| openblas-devel| 0.3.3及以上     |
| which         | 2.21           |
| python3       | 3.6及以上   |
| binutils      | 2.27及以上  |
注意：
openblas-devel的头文件安装在/usr/include下，一般是默认路径

使用升级三方件包（gcc14.3、openssl 3.x）时，上述系统依赖可由包根目录的 `setup-build-env.sh` 一键安装（在上述列表基础上另含 perl-IPC-Cmd、python3-pyyaml、dkms），并同步完成包内 gcc14.3/cmake/JDK 工具链校验及编译环境文件 ogbuild.env 生成，详见[使用命令编译代码](#使用命令编译代码)。

```shell
yum install libaio-devel flex bison ncurses-devel glibc-devel patch readline-devel libedit-devel libxml2-devel lz4-devel numactl-devel unixODBC-devel java-1.8.0-openjdk-devel openblas-devel which python3 binutils
### centos中安装lsb_release
yum install redhat-lsb-core
### centos中安装openblas-devel
yum install epel-release
yum install openblas-devel
### openEuler安装lsb_release
yum install dkms
# openEuler默认将lsb_release安装在/usr/lib/dkms路径下，可通过建立软链接的形式实现命令直接调用
ln -s /usr/lib/dkms/lsb_release /usr/bin/lsb_release
```

### 下载openGauss

可以从开源社区下载openGauss-server和openGauss-third_party。

https://opengauss.org/zh/

可以通过以下网站获取编译好的binarylibs。下载后请解压缩并重命名为**binarylibs**。

各版本和分支对应编译好的三方库二进制地址如下：

<table>
    <tr>
    	<td>分支</td>
        <td>tag</td>
        <td>gcc版本</td>
        <td>下载路径</td>
    </tr>
    <tr>
    	<td rowspan=2>1.0.0</td>
        <td>v1.0.0</td>
        <td rowspan=2>gcc7.3</td>
        <td rowspan=2><a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/1.0.0/openGauss-third_party_binarylibs.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/1.0.0/openGauss-third_party_binarylibs.tar.gz</a></td>
        <tr><td>v1.0.1</td></tr> 
    </tr>
    <tr>
    	<td rowspan=1>1.1.0</td>
        <td>v1.1.0</td>
        <td>gcc7.3</td>
        <td rowspan=1><a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/1.1.0/openGauss-third_party_binarylibs.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/1.1.0/openGauss-third_party_binarylibs.tar.gz</a></td>
    </tr>
    <tr>
    	<td rowspan=6>2.0.0</td>
        <td>v2.0.0</td>
        <td rowspan=6>gcc7.3</td>
        <td rowspan=6><a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/2.0.0/openGauss-third_party_binarylibs.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/2.0.0/openGauss-third_party_binarylibs.tar.gz</a></td>
        <tr><td>v2.0.1</td></tr>
        <tr><td>v2.0.2</td></tr>
        <tr><td>v2.0.3</td></tr>
        <tr><td>v2.0.4</td></tr>
        <tr><td>v2.0.5</td></tr>
    </tr>
    <tr>
        <td rowspan=1>2.1.0</td>
        <td>v2.1.0</td>
        <td>gcc7.3</td>
        <td rowspan=1><a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/2.1.0/openGauss-third_party_binarylibs.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/2.1.0/openGauss-third_party_binarylibs.tar.gz</a></td>
    </tr>
    <tr>
        <td rowspan=4>3.0.0</td>
        <td>v3.0.0</td>
        <td rowspan=4>gcc7.3</td>
        <td rowspan=3><a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/3.0.0/openGauss-third_party_binarylibs.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/3.0.0/openGauss-third_party_binarylibs.tar.gz</a></td>
        <tr><td>v3.0.1</td></tr>
        <tr><td>v3.0.2</td></tr>
        <tr><td>v3.0.3</td>
        <td rowspan=1>
            <strong>openEuler_arm:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/3.0.0/binarylibs/openGauss-third_party_binarylibs_openEuler_arm-3.0.3.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/3.0.0/binarylibs/openGauss-third_party_binarylibs_openEuler_arm-3.0.3.tar.gz</a> <br/>
            <strong>openEuler_x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/3.0.0/binarylibs/openGauss-third_party_binarylibs_openEuler_x86_64-3.0.3.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/3.0.0/binarylibs/openGauss-third_party_binarylibs_openEuler_x86_64-3.0.3.tar.gz</a><br/>
            <strong>Centos_x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/3.0.0/binarylibs/openGauss-third_party_binarylibs_Centos7.6_x86_64-3.0.3.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/3.0.0/binarylibs/openGauss-third_party_binarylibs_Centos7.6_x86_64-3.0.3.tar.gz</a></td></tr>
        </tr>
    <tr>
        <td rowspan=2>3.1.0</td>
        <td>v3.1.0</td>
        <td rowspan=2>gcc7.3</td>
        <td rowspan=2>
           <strong>openEuler_arm:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/3.1.0/binarylibs/openGauss-third_party_binarylibs_openEuler_arm.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/3.1.0/binarylibs/openGauss-third_party_binarylibs_openEuler_arm.tar.gz</a><br/>
            <strong>openEuler_x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/3.1.0/binarylibs/openGauss-third_party_binarylibs_openEuler_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/3.1.0/binarylibs/openGauss-third_party_binarylibs_openEuler_x86_64.tar.gz</a><br/>
            <strong>Centos_x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/3.1.0/binarylibs/openGauss-third_party_binarylibs_Centos7.6_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/3.1.0/binarylibs/openGauss-third_party_binarylibs_Centos7.6_x86_64.tar.gz</a>
        </tr>
    </tr>
    <tr><td>v3.1.1</td></tr>
    <tr>
        <td rowspan=1>5.0.0</td>
        <td>v5.0.0</td>
        <td>gcc7.3</td>
        <td rowspan=1>
            <strong>openEuler 20.03 arm:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.0.0/binarylibs/openGauss-third_party_binarylibs_openEuler_arm.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.0.0/binarylibs/openGauss-third_party_binarylibs_openEuler_arm.tar.gz</a><br/>
            <strong>openEuler 20.03 x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.0.0/binarylibs/openGauss-third_party_binarylibs_openEuler_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.0.0/binarylibs/openGauss-third_party_binarylibs_openEuler_x86_64.tar.gz</a><br/>
            <strong>Centos_x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.0.0/binarylibs/openGauss-third_party_binarylibs_Centos7.6_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.0.0/binarylibs/openGauss-third_party_binarylibs_Centos7.6_x86_64.tar.gz</a><br/>
            <strong>openEuler 22.03 arm:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.0.0/binarylibs_2203/openGauss-third_party_binarylibs_openEuler_2203_arm.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.0.0/binarylibs_2203/openGauss-third_party_binarylibs_openEuler_2203_arm.tar.gz</a><br/>
            <strong>openEuler 22.03 x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.0.0/binarylibs_2203/openGauss-third_party_binarylibs_openEuler_2203_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.0.0/binarylibs_2203/openGauss-third_party_binarylibs_openEuler_2203_x86_64.tar.gz</a></td>
        </tr>
    </tr>
    <tr>
        <td rowspan=2>5.1.0</td>
        <td rowspan=2>v5.1.0</td>
        <td>gcc7.3</td>
        <td rowspan=1>
            <strong>openEuler 20.03 arm:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.1.0/binarylibs/gcc7.3/openGauss-third_party_binarylibs_openEuler_arm.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.1.0/binarylibs/gcc7.3/openGauss-third_party_binarylibs_openEuler_arm.tar.gz</a><br/>
            <strong>openEuler 20.03 x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.1.0/binarylibs/gcc7.3/openGauss-third_party_binarylibs_openEuler_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.1.0/binarylibs/gcc7.3/openGauss-third_party_binarylibs_openEuler_x86_64.tar.gz</a><br/>
            <strong>Centos_x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.1.0/binarylibs/gcc7.3/openGauss-third_party_binarylibs_Centos7.6_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.1.0/binarylibs/gcc7.3/openGauss-third_party_binarylibs_Centos7.6_x86_64.tar.gz</a><br/>
            <strong>openEuler 22.03 arm:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.1.0/binarylibs/gcc7.3/openGauss-third_party_binarylibs_openEuler_2203_arm.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.1.0/binarylibs/gcc7.3/openGauss-third_party_binarylibs_openEuler_2203_arm.tar.gz</a><br/>
            <strong>openEuler 22.03 x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.1.0/binarylibs/gcc7.3/openGauss-third_party_binarylibs_openEuler_2203_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.1.0/binarylibs/gcc7.3/openGauss-third_party_binarylibs_openEuler_2203_x86_64.tar.gz</a></td>
        </tr>
        <td>gcc10.3</td>
        <td rowspan=1>
            <strong>openEuler 20.03 arm:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.1.0/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_arm.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.1.0/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_arm.tar.gz</a><br/>
            <strong>openEuler 20.03 x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.1.0/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.1.0/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_x86_64.tar.gz</a><br/>
            <strong>Centos_x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.1.0/binarylibs/gcc10.3/openGauss-third_party_binarylibs_Centos7.6_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.1.0/binarylibs/gcc10.3/openGauss-third_party_binarylibs_Centos7.6_x86_64.tar.gz</a><br/>
            <strong>openEuler 22.03 arm:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.1.0/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_2203_arm.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.1.0/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_2203_arm.tar.gz</a><br/>
            <strong>openEuler 22.03 x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.1.0/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_2203_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/5.1.0/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_2203_x86_64.tar.gz</a></td>
        </tr>
    </tr>
    <tr>
        <td rowspan=2>6.0.0</td>
        <td rowspan=1>v6.0.0-v6.0.3</td>
        <td>gcc10.3</td>
        <td rowspan=1>
           <strong>openEuler_arm:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.0/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_arm.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.0/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_arm.tar.gz</a><br/>
            <strong>openEuler_x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.0/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.0/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_x86_64.tar.gz</a><br/>
            <strong>Centos_x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.0/binarylibs/gcc10.3/openGauss-third_party_binarylibs_Centos7.6_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.0/binarylibs/gcc10.3/openGauss-third_party_binarylibs_Centos7.6_x86_64.tar.gz</a><br/>
            <strong>openEuler 22.03 arm:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.0/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_2203_arm.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.0/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_2203_arm.tar.gz</a><br/>
            <strong>openEuler 22.03 x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.0/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_2203_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.0/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_2203_x86_64.tar.gz</a></td>
        </tr>
    </tr>
    <tr>
        <td rowspan=1>v6.0.5-v6.0.6</td>
        <td>gcc10.3</td>
        <td rowspan=1>
           <strong>openEuler_arm:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.6/binarylibs/openGauss-third_party_binarylibs_openEuler_arm.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.6/binarylibs/openGauss-third_party_binarylibs_openEuler_arm.tar.gz</a><br/>
            <strong>openEuler_x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.6/binarylibs/openGauss-third_party_binarylibs_openEuler_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.6/binarylibs/openGauss-third_party_binarylibs_openEuler_x86_64.tar.gz</a><br/>
            <strong>Centos_x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.6/binarylibs/openGauss-third_party_binarylibs_Centos7.6_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.6/binarylibs/openGauss-third_party_binarylibs_Centos7.6_x86_64.tar.gz</a><br/>
            <strong>openEuler 22.03 arm:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.6/binarylibs/openGauss-third_party_binarylibs_openEuler_2203_arm.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.6/binarylibs/openGauss-third_party_binarylibs_openEuler_2203_arm.tar.gz</a><br/>
            <strong>openEuler 22.03 x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.6/binarylibs/openGauss-third_party_binarylibs_openEuler_2203_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.6/binarylibs/openGauss-third_party_binarylibs_openEuler_2203_x86_64.tar.gz</a>
            <strong>openEuler 24.03 arm:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.6/binarylibs/openGauss-third_party_binarylibs_openEuler_2403_arm.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.6/binarylibs/openGauss-third_party_binarylibs_openEuler_2403_arm.tar.gz</a><br/>
            <strong>openEuler 24.03 x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.6/binarylibs/openGauss-third_party_binarylibs_openEuler_2403_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/6.0.6/binarylibs/openGauss-third_party_binarylibs_openEuler_2403_x86_64.tar.gz</a></td>
        </tr>
    </tr>
    <tr>
        <td rowspan=1>7.0.0</td>
        <td rowspan=1></td>
        <td>gcc10.3</td>
        <td rowspan=1>
           <strong>openEuler_arm:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_arm.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_arm.tar.gz</a><br/>
            <strong>openEuler_x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_x86_64.tar.gz</a><br/>
            <strong>Centos_x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc10.3/openGauss-third_party_binarylibs_Centos7.6_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc10.3/openGauss-third_party_binarylibs_Centos7.6_x86_64.tar.gz</a><br/>
            <strong>openEuler 22.03 arm:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_2203_arm.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_2203_arm.tar.gz</a><br/>
            <strong>openEuler 22.03 x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_2203_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_2203_x86_64.tar.gz</a><br/>
            <strong>openEuler 24.03 arm:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_2403_arm.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_2403_arm.tar.gz</a><br/>
            <strong>openEuler 24.03 x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_2403_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc10.3/openGauss-third_party_binarylibs_openEuler_2403_x86_64.tar.gz</a></td>
        </tr>
    </tr>
    <tr>
        <td rowspan=1>master</td>
        <td rowspan=1></td>
        <td>gcc14.3</td>
        <td rowspan=1>
           <strong>openEuler_arm:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc14.3/openGauss-third_party_binarylibs_openEuler_arm.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc14.3/openGauss-third_party_binarylibs_openEuler_arm.tar.gz</a><br/>
            <strong>openEuler_x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc14.3/openGauss-third_party_binarylibs_openEuler_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc14.3/openGauss-third_party_binarylibs_openEuler_x86_64.tar.gz</a><br/>
            <strong>Centos_x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc14.3/openGauss-third_party_binarylibs_Centos7.6_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc14.3/openGauss-third_party_binarylibs_Centos7.6_x86_64.tar.gz</a><br/>
            <strong>openEuler 22.03 arm:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc14.3/openGauss-third_party_binarylibs_openEuler_2203_arm.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc14.3/openGauss-third_party_binarylibs_openEuler_2203_arm.tar.gz</a><br/>
            <strong>openEuler 22.03 x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc14.3/openGauss-third_party_binarylibs_openEuler_2203_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc14.3/openGauss-third_party_binarylibs_openEuler_2203_x86_64.tar.gz</a><br/>
            <strong>openEuler 24.03 arm:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc14.3/openGauss-third_party_binarylibs_openEuler_2403_arm.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc14.3/openGauss-third_party_binarylibs_openEuler_2403_arm.tar.gz</a><br/>
            <strong>openEuler 24.03 x86:</strong> <a href="https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc14.3/openGauss-third_party_binarylibs_openEuler_2403_x86_64.tar.gz">https://opengauss.obs.cn-south-1.myhuaweicloud.com/latest/binarylibs/gcc14.3/openGauss-third_party_binarylibs_openEuler_2403_x86_64.tar.gz</a></td>
        </tr>
    </tr>
</table>

注：6.0.0及以后的版本请使用gcc10.3的三方库进行编译

注：8.0.0及以后的版本请使用gcc14.3的三方库进行编译

注：社区下载的 binarylibs 均为 gcc10.3 + openssl 1.1.1 版本。如需使用升级三方件（gcc14.3、openssl 3.x），社区暂无对应下载，请自行编译 openGauss-third_party 获取，见[编译第三方软件](#编译第三方软件)。

现在我们已经拥有完整的openGauss代码，把它存储在以下目录中（以sda为例）。

- /sda/openGauss-server
- /sda/binarylibs
- /sda/openGauss-third_party

### 编译第三方软件

在编译openGauss之前，需要先编译openGauss依赖的开源及第三方软件。这些开源及第三方软件存储在openGauss-third_party代码仓库中，通常只需要构建一次。如果开源软件有更新，需要重新构建软件。

用户也可以直接从**binarylibs**库中获取开源软件编译和构建的输出文件。

如果你想自己编译第三方软件，请到openGauss-third_party仓库查看详情。 

执行完上述脚本后，最终编译和构建的结果保存在与**openGauss-third_party**同级的**binarylibs**目录下。在编译**openGauss-server**时会用到这些文件。

升级三方件（gcc14.3、openssl 3.x、cmake 3.28、JDK 包内化）使用 openGauss-third_party 对应升级分支构建：构建产出的发布包根目录自带 `setup-build-env.sh`（工具链校验、系统依赖安装及编译环境文件 ogbuild.env 一键配置），工具链全部内置于包内 buildtools/（gcc14.3、cmake、JDK）。将发布包解压为 **binarylibs** 后，即可按后文 cmake 编译方式或 build.sh --cmake 方式编译 openGauss-server。

### 代码编译

#### 使用build.sh编译代码

openGauss-server中的build.sh是编译过程中的重要脚本工具。该工具集成了软件安装编译和产品安装包编译功能，可快速进行代码编译和打包。

参数说明请见以下表格。

| 选项  | 缺省值                       | 参数                                   | 说明                                              |
| :---- | :--------------------------- | :------------------------------------- | :------------------------------------------------ |
| -h    | 请勿使用此选项。             | -                                      | 帮助菜单。                                        |
| -m    | release                      | [debug &#124; release &#124; memcheck] | 选择目标版本。                                    |
| -3rd  | ${Code directory}/binarylibs | [binarylibs path]                      | 指定binarylibs路径。该路径必须是绝对路径。        |
| --cmake  | -             | -                                      | 使用cmake方式编译。                      |
| --cmake_opt | -          | [cmake option]                         | 向 cmake 追加自定义选项，如 --cmake_opt "-DCMAKE_EXPORT_COMPILE_COMMANDS=ON"。 |
| -pkg  | 请勿使用此选项。             | -                                      | 将代码编译结果压缩至安装包。                      |
| -nopt | 请勿使用此选项。             | -                                      | 如果使用此功能，则对鲲鹏平台的相关CPU不进行优化。 |

> **注意** 
>
> - **-m [debug | release | memcheck]** 表示有三个目标版本可以选择：
>    - **release**：生成release版本的二进制程序。此版本编译时，通过配置GCC高级优化选项，去除内核调试代码。此选项通常在生成环境或性能测试环境中使用。
>    - **debug**：表示生成debug版本的二进制程序。此版本编译时，增加了内核代码调试功能，一般用于开发自测环境。
>    - **memcheck**：表示生成memcheck版本的二进制程序。此版本编译时，在debug版本的基础上增加了ASAN功能，用于定位内存问题。
> - **-3rd [binarylibs path]**为**binarylibs**的路径。默认设置为当前代码文件夹下存在**binarylibs**，因此如果**binarylibs**被移至**openGauss-server**中，或者在**openGauss-server**中创建了到**binarylibs**的软链接，则不需要指定此参数。但请注意，这样做的话，该文件很容易被**git clean**命令删除。
> - 升级三方件（gcc14.3、openssl 3.x）请使用 **--cmake** 编译：make 方式（configure 通道）未适配 openssl 3.x，keymgr 等模块会编译失败。
> - 该脚本中的每个选项都有一个默认值。选项数量少，依赖简单。因此，该脚本易于使用。如果实际需要的参数值与默认值不同，请根据实际情况配置。

现在你已经知晓build.sh的用法，只需使用如下命令即可编译openGauss-server。

```
[user@linux openGauss-server]$ sh build.sh -m [debug | release | memcheck] -3rd [binarylibs path] --cmake
```

举例： 

```
[user@linux openGauss-server]$ sh build.sh --cmake       # 编译安装release版本的openGauss。需代码目录下有binarylibs或者其软链接，否则将会失败。
[user@linux openGauss-server]$ sh build.sh -m debug -3rd /sda/binarylibs --cmake    # 编译安装debug版本的openGauss
```

编译后的软件安装路径为：**/sda/openGauss-server/mppdb_temp_install**（--cmake 通道固定安装到源码目录下 mppdb_temp_install）

编译后的二进制文件路径为：**/sda/openGauss-server/mppdb_temp_install/bin**

编译日志： **build/script/makemppdb_pkg.log**（cmake方式；make方式为 make_compile.log）

#### 使用命令编译代码

使用命令编译代码提供make和cmake两种编译方式，选择其中一种方式即可。两种方式均支持社区官方 binarylibs（gcc10.3、openssl 1.1.1）与升级三方件包（gcc14.3、openssl 3.x）：configure 通道默认 `with_openssl3=yes`，与 cmake 通道同源注入 `-DENABLE_OPENSSL3`。

**make编译方式：**

> **注意**
>
> - make 方式同样适用于升级三方件包（gcc14.3、openssl 3.x）：configure 通道硬编码 `with_openssl3=yes`，经 Makefile.global 注入 `-DENABLE_OPENSSL3`，keymgr 的 `EVP_PKEY_set_alias_type` 调用（OpenSSL 3.x 已移除）已被 `#ifndef ENABLE_OPENSSL3` 保护跳过，与 cmake 通道行为一致。
> - 包发布口径（`setup-build-env.sh`/ogbuild.env、build.sh --cmake、安装包打包）均以 cmake 方式为准，升级三方件日常构建请优先使用 cmake 方式或 build.sh --cmake。

1. 获取对应的开源三方库二进制文件：

   从3.1.0分支和3.0.3 tag开始，对于不同的环境提供不同的开源三方库二进制文件。 目前社区提供Centos_x86_64, openEuler_aarch64, openEuler_x86_64三种平台的三方库二进制。
   可以从对应地址下载 [下载openGauss](#下载opengauss)

2. 配置环境变量

   ```
   export CODE_BASE=________     # openGauss-server的路径
   export BINARYLIBS=________    # binarylibs的路径
   export GAUSSHOME=$CODE_BASE/dest/    # 编译安装目录（第 3 步 --prefix 取该值），勿留空，风险见第 3 步注意
   export GCC_PATH=$BINARYLIBS/buildtools/________    # gcc的版本目录，按三方包中实际目录填写：社区binarylibs一般有gcc7.3或gcc10.3两种，升级三方件包为gcc14.3
   export CC=$GCC_PATH/gcc/bin/gcc
   export CXX=$GCC_PATH/gcc/bin/g++
   export LD_LIBRARY_PATH=$GAUSSHOME/lib:$GCC_PATH/gcc/lib64:$GCC_PATH/isl/lib:$GCC_PATH/mpc/lib/:$GCC_PATH/mpfr/lib/:$GCC_PATH/gmp/lib/:$LD_LIBRARY_PATH
   export PATH=$GAUSSHOME/bin:$GCC_PATH/gcc/bin:$PATH

   ```

3. 选择一个版本进行配置。

   **debug**版本：

   ```
   # gcc14.3.1版本 （一般用于openEuler + ARM架构）
   ./configure --gcc-version=14.3.1 CC=g++ CFLAGS='-O0' --prefix=$GAUSSHOME --3rd=$BINARYLIBS --enable-debug --enable-cassert --enable-thread-safety --with-readline --without-zlib

   # gcc10.3.1版本（一般用于openEuler + ARM架构）
   ./configure --gcc-version=10.3.1 CC=g++ CFLAGS='-O0' --prefix=$GAUSSHOME --3rd=$BINARYLIBS --enable-debug --enable-cassert --enable-thread-safety --with-readline --without-zlib

   # gcc10.3.0版本
   ./configure --gcc-version=10.3.0 CC=g++ CFLAGS='-O0' --prefix=$GAUSSHOME --3rd=$BINARYLIBS --enable-debug --enable-cassert --enable-thread-safety --with-readline --without-zlib

   ```

   **release**版本：

   ```
   # gcc14.3.1版本 （一般用于openEuler + ARM架构）
   ./configure --gcc-version=14.3.0 CC=g++ CFLAGS="-O2 -g3" --prefix=$GAUSSHOME --3rd=$BINARYLIBS --enable-thread-safety --with-readline --without-zlib

   # gcc10.3.1版本（一般用于openEuler + ARM架构）
   ./configure --gcc-version=10.3.1 CC=g++ CFLAGS="-O2 -g3" --prefix=$GAUSSHOME --3rd=$BINARYLIBS --enable-thread-safety --with-readline --without-zlib

   # gcc10.3.0版本
   ./configure --gcc-version=10.3.0 CC=g++ CFLAGS="-O2 -g3" --prefix=$GAUSSHOME --3rd=$BINARYLIBS --enable-thread-safety --with-readline --without-zlib

   ```

   **memcheck**版本：

   ```
   # gcc14.3.1版本 （一般用于openEuler + ARM架构）
   ./configure --gcc-version=14.3.0 CC=g++ CFLAGS='-O0' --prefix=$GAUSSHOME --3rd=$BINARYLIBS --enable-debug --enable-cassert --enable-thread-safety --with-readline --without-zlib --enable-memory-check

   # gcc10.3.1版本（一般用于openEuler + ARM架构）
   ./configure --gcc-version=10.3.1 CC=g++ CFLAGS='-O0' --prefix=$GAUSSHOME --3rd=$BINARYLIBS --enable-debug --enable-cassert --enable-thread-safety --with-readline --without-zlib --enable-memory-check

   # gcc10.3.0版本
   ./configure --gcc-version=10.3.0 CC=g++ CFLAGS='-O0' --prefix=$GAUSSHOME --3rd=$BINARYLIBS --enable-debug --enable-cassert --enable-thread-safety --with-readline --without-zlib --enable-memory-check

   ```

   > **注意** 
   >
   > - **[debug | release | memcheck]** 表示有三个目标版本可用。 
   > - 在**ARM**平台上，需要把 **-D__USE_NUMA** 添加至 **CFLAGS** 中。
   > - 在**ARMv8.1**及以上平台（如鲲鹏920），需要把 **-D__ARM_LSE** 添加至**CFLAGS**中。
   > - 如果**binarylibs**被移至**openGauss-server**中，或者在**openGauss-server**中创建了到**binarylibs**的软链接，则不需要指定 **--3rd** 参数。但请注意，这样做的话，该文件很容易被`git clean`命令删除。
   > - **GAUSSHOME 不能为空**：configure 的 `--prefix=$GAUSSHOME` 即安装目录，为空时 `make install` 会把头文件/产物写入系统根目录（/include 等）；其中平铺的 CM 变体头（src/include/cm/）会遮蔽 src/include/libpq，导致后续 build.sh --cmake 构建在 libpq 处必败（CMConnStatusType 报错）

4. 执行以下命令编译openGauss：

   ```
   [user@linux openGauss-server]$ make -sj
   [user@linux openGauss-server]$ make install -sj
   ```

5. `make install` 正常结束（无报错输出）即表示编译和安装成功；可执行 `ls $GAUSSHOME/bin/gaussdb` 确认产物存在。

- 编译后的软件安装路径为: **$GAUSSHOME**。
- 编译后的二进制文件存放路径为：**$GAUSSHOME/bin**。

**cmake编译方式：**

1. 获取对应的开源三方库二进制文件

2. 配置环境变量

   > 推荐方式：在三方件包（binarylibs）根目录以 root 执行 `bash setup-build-env.sh`（校验包内 gcc14.3/cmake 工具链、安装内核编译系统依赖（含 java-1.8.0-openjdk-devel），并在脚本同目录生成 **ogbuild.env**），然后 `source ogbuild.env` 即可替代下述手工导出——ogbuild.env 已含 CC/CXX/LD_LIBRARY_PATH/PATH/JAVA_HOME/THIRD_BIN_PATH/BUILD_TUPLE/DEBUG_TYPE，及安装目录 `PREFIX_HOME`/`GAUSSHOME` 两行。安装目录指定：执行时传 `PREFIX_HOME=<内核源码根>/openGauss-server/mppdb_temp_install bash setup-build-env.sh`；未传时写入占位路径，source 后须改为实际路径再编译。

   ```
    #### 选择版本、平台信息
    export DEBUG_TYPE=release    # fastcheck 回归需 debug 版本（cassert），请设为 debug
    export BUILD_TUPLE=x86_64
    ##### 导入三方库环境变量 
    export THIRD_BIN_PATH=________ 
    ##### JAVA_HOME 指向系统 JDK 1.8（yum 安装 java-1.8.0-openjdk-devel，默认 /usr/lib/jvm/java）
    ##### gcc 版本无需手工指定，cmake 按 buildtools/gcc14.3 自动映射；THIRD_BIN_PATH/DEBUG_TYPE/BUILD_TUPLE 为 cmake 配置硬消费项
    export JAVA_HOME=/usr/lib/jvm/java
    export PATH=${JAVA_HOME}/bin:$PATH
    export CC=$THIRD_BIN_PATH/buildtools/gcc14.3/gcc/bin/gcc
    export CXX=$THIRD_BIN_PATH/buildtools/gcc14.3/gcc/bin/g++
    export LD_LIBRARY_PATH=$THIRD_BIN_PATH/buildtools/gcc14.3/gcc/lib64:$THIRD_BIN_PATH/buildtools/gcc14.3/isl/lib:$THIRD_BIN_PATH/buildtools/gcc14.3/mpc/lib:$THIRD_BIN_PATH/buildtools/gcc14.3/mpfr/lib:$THIRD_BIN_PATH/buildtools/gcc14.3/gmp/lib:$LD_LIBRARY_PATH
    ##### x86_64 且 gcc>=11：关闭 datavec AVX-512 运行时分派（cmake 与 configure 方式均依赖；
    ##### build.sh --cmake 通道自动注入，setup-build-env.sh 生成的 ogbuild.env 已按条件写入）
    case " ${CXXFLAGS:-} " in *" DISABLE_DISPATCH "*) ;; *) export CXXFLAGS="-DDISABLE_DISPATCH ${CXXFLAGS:-}" ;; esac
    ##### 安装目录：必须指向源码目录下的 mppdb_temp_install（与 build.sh --cmake 通道一致）。
    ##### 留空会使 make install 把头文件/产物安装到系统根目录（/include 等），其中平铺的 CM 变体头
    ##### 会遮蔽 src/include/libpq，导致后续 build.sh --cmake 构建在 libpq 处必败（CMConnStatusType 报错）。
    ##### 若三方件包 setup-build-env.sh 执行时已传 PREFIX_HOME，其生成的 ogbuild.env 已含下面两行，无需重复导出
    export PREFIX_HOME=________/openGauss-server/mppdb_temp_install
    export GAUSSHOME=$PREFIX_HOME
    export LD_LIBRARY_PATH=$GAUSSHOME/lib:$LD_LIBRARY_PATH
    export PATH=$GAUSSHOME/bin:$PATH
   
   ```
3. 选择一个版本进行配置

   ```
   # cmake编译版本选择由第二步中 DEBUG_TYPE 环境变量配置
   # 升级三方件 openssl 为 3.x：必须开启 ENABLE_OPENSSL3（内核按该宏走 OpenSSL3 分支，build.sh --cmake 通道已默认带上）
   # DISABLE_DISPATCH：第 2 步已随 CXXFLAGS 导出；显式再传一次用于覆盖旧缓存——
   # cmake_build 目录已配置过时 CMAKE_CXX_FLAGS 已缓存，重跑 cmake 不读取环境 CXXFLAGS
   mkdir cmake_build && cd cmake_build
   cmake .. -DCMAKE_CXX_FLAGS="-DDISABLE_DISPATCH" -DCMAKE_INSTALL_PREFIX=$GAUSSHOME -DENABLE_MULTIPLE_NODES=OFF -DENABLE_THREAD_SAFETY=ON -DENABLE_READLINE=ON -DENABLE_MOT=ON -DENABLE_OPENSSL3=ON
   # openEuler22.03或openEuler24.03版本
   cmake .. -DCMAKE_CXX_FLAGS="-DDISABLE_DISPATCH" -DCMAKE_INSTALL_PREFIX=$GAUSSHOME -DENABLE_MULTIPLE_NODES=OFF -DENABLE_THREAD_SAFETY=ON -DENABLE_READLINE=ON -DENABLE_MOT=ON -DENABLE_OPENSSL3=ON -DENABLE_OPENEULER_MAJOR=ON
   ```

    > **注意**
    > 
    > - openEuler22.03和openEuler24.03版本需要加 **-DENABLE_OPENEULER_MAJOR=ON**
    > - 升级三方件（openssl 3.x）需要加 **-DENABLE_OPENSSL3=ON**，否则 keymgr 等模块按 OpenSSL 1.1.1 API 编译会失败
    > - **-DCMAKE_CXX_FLAGS="-DDISABLE_DISPATCH"**：x86_64 且 gcc>=11（如 gcc14.3）时关闭 datavec AVX-512 运行时分派，否则 bitutils.cpp 报 target specific option mismatch；其他平台传入无副作用。CMake 对缓存变量仅在首次配置时读取环境变量，故对该参数做显式传参，全新/已有缓存目录均生效
    > - **PREFIX_HOME/GAUSSHOME 必须指向源码目录下的 mppdb_temp_install**（第 2 步）：cmake 安装前缀取自该变量（第 3 步命令已显式传 `-DCMAKE_INSTALL_PREFIX=$GAUSSHOME` 双重保险），为空时 `make install` 会把头文件/产物写入系统根目录（/include 等），平铺的 CM 变体头会遮蔽 src/include/libpq，导致后续 build.sh --cmake 构建在 libpq 处必败（CMConnStatusType 报错）

4. 执行以下命令编译

   ```
   [user@linux cmake_build]$ make -sj && make install -sj
   ```

5. 编译完成

    - 编译后的软件安装路径为: **$GAUSSHOME**。
    - 编译后的二进制文件存放路径为：**$GAUSSHOME/bin**。

### 编译安装包 

请先阅读[使用build.sh编译](#使用build.sh编译)章节，了解build.sh的用法，以及如何使用该脚本编译openGauss。

现在，只需添加一个-pkg选项，就可以编译安装包。升级三方件（gcc14.3）推荐使用 `--cmake` 通道。

```
[user@linux openGauss-server]$ sh build.sh -m [debug | release | memcheck] -3rd [binarylibs path] --cmake -pkg
```

举例：

```
sh build.sh --cmake -pkg       # 生成release版本的openGauss安装包。需代码目录下有binarylibs或者其软链接，否则将会失败。
sh build.sh -m debug -3rd /sdc/binarylibs --cmake -pkg   # 生成debug版本的openGauss安装包
```

- 生成的安装包存放目录：**./package**。
- 编译日志： **build/script/makemppdb_pkg.log**（cmake方式；make方式为 make_compile.log）
- 安装包打包日志： **./package/make_package.log**

### 运行Fastcheck

Fastcheck用于快速执行回归测试。运行前需要先准备openGauss源码、对应平台的binarylibs，并完成数据库编译和安装。

1. 配置环境变量。

   ```
   export CODE_BASE=/data/openGauss-server
   export BINARYLIBS=/data/openGauss-third_party_binarylibs
   export GAUSSHOME=$CODE_BASE/mppdb_temp_install    # 编译安装目录，须与 cmake 编译方式第 2 步的 PREFIX_HOME/GAUSSHOME 一致，勿留空（风险见 cmake 方式第 3 步注意）
   export PREFIX_HOME=$GAUSSHOME    # single_check.sh 等测试脚本消费项，与 GAUSSHOME 保持一致
   export GCC_PATH=$BINARYLIBS/buildtools/gcc14.3
   export CC=$GCC_PATH/gcc/bin/gcc
   export CXX=$GCC_PATH/gcc/bin/g++
   export LD_LIBRARY_PATH=$GAUSSHOME/lib:$GCC_PATH/gcc/lib64:$GCC_PATH/isl/lib:$GCC_PATH/mpc/lib/:$GCC_PATH/mpfr/lib/:$GCC_PATH/gmp/lib/:$LD_LIBRARY_PATH
   export PATH=$GAUSSHOME/bin:$GCC_PATH/gcc/bin:$PATH
   ```

   其中`CODE_BASE`为openGauss-server源码目录，`BINARYLIBS`为三方库目录。`GAUSSHOME` 为编译安装目录（第 4 步 `make install` 的落点），须与前文 cmake 编译方式第 2 步的 `PREFIX_HOME`/`GAUSSHOME` 指向一致（源码目录下 mppdb_temp_install），为空会把产物写入系统根目录（/include 等）。升级三方件统一使用 gcc14.3 工具链，`GCC_PATH` 取 `$BINARYLIBS/buildtools/gcc14.3`（若工具链由环境软链生成，目录名以 buildtools 下实际为准）。

2. 准备测试用例文件。

   将测试SQL文件放到`src/test/regress/sql`目录，将期望输出文件放到`src/test/regress/expected`目录。例如新增`testname`用例时，需要准备：

   ```
   $CODE_BASE/src/test/regress/sql/testname.sql
   $CODE_BASE/src/test/regress/expected/testname.out
   ```

   放入文件后请检查文件权限和文件格式，必要时使用`chmod`、`chown`和`dos2unix`处理。

3. 将用例加入调度文件。

   编辑`src/test/regress/parallel_schedule0`，添加如下内容：

   ```
   test: testname
   ```

4. 配置、编译并安装openGauss。

   升级三方件（openssl 3.x）不支持 configure 方式（make 通道未适配），请按前文**cmake编译方式**完成 debug 编译安装，关键项：`DEBUG_TYPE=debug`（cassert）、`-DENABLE_OPENSSL3=ON`、`-DCMAKE_CXX_FLAGS="-DDISABLE_DISPATCH"`：

   ```
   cd $CODE_BASE
   export DEBUG_TYPE=debug
   mkdir cmake_build && cd cmake_build
   # -DENABLE_OPENEULER_MAJOR=ON 仅 openEuler22.03/24.03 需要，其他平台可去掉
   cmake .. -DCMAKE_CXX_FLAGS="-DDISABLE_DISPATCH" -DCMAKE_INSTALL_PREFIX=$GAUSSHOME -DENABLE_MULTIPLE_NODES=OFF -DENABLE_THREAD_SAFETY=ON -DENABLE_READLINE=ON -DENABLE_MOT=ON -DENABLE_OPENSSL3=ON -DENABLE_OPENEULER_MAJOR=ON
   make -sj && make install -sj
   ```

   编译安装完成后 `$GAUSSHOME/bin/gaussdb` 为 debug（cassert）版本，方可执行 fastcheck；已存在 cmake_build 缓存时重新 `cmake` 增量生效。

5. 执行Fastcheck。

   ```
   cd $CODE_BASE/src/test/regress
   make fastcheck_single
   ```

   执行结束后，根据屏幕输出和`src/test/regress/results`、`src/test/regress/regression.diffs`中的结果确认用例是否通过。

> **提示**
>
> 如果还没有确定期望输出，可以先临时创建只包含目标用例的`parallel_schedule`文件并执行一次`make fastcheck_single`，再根据生成的diff整理`expected/testname.out`。

## 快速入门

参考[快速入门](https://opengauss.org/zh/docs/2.0.0/docs/Quickstart/Quickstart.html)。

## 文档

更多安装指南、教程和API请参考[用户文档](https://atomgit.com/opengauss/docs)。

## 社区

### 治理

查看openGauss是如何实现开放[治理](https://atomgit.com/opengauss/community/blob/master/governance.md)。

### 交流

- WeLink：开发者的交流平台。
- IRC频道：`#opengauss-meeting`（仅用于会议纪要）。
- 邮件列表：https://opengauss.org/zh/community/onlineCommunication/

## 贡献

欢迎大家来参与贡献。详情请参阅我们的[社区贡献](https://opengauss.org/zh/contribution/)。

## 发行说明

请参见[发行说明](https://opengauss.org/zh/docs/2.0.0/docs/Releasenotes/Releasenotes.html)。

## 许可证

[MulanPSL-2.0](http://license.coscl.org.cn/MulanPSL2)
