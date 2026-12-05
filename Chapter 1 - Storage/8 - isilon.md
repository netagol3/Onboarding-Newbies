# Isilon OneFS (PowerScale) 🗄️

## Overview
We have migrated our Data Lake from a traditional Cloudera HDFS ecosystem to Dell PowerScale (Isilon). Unlike HDFS, OneFS uses a symmetric architecture where every node is identical and the "NameNode" functionality is distributed across the entire cluster, rather than living on one or two dedicated machines.

**Study how OneFS replaces a centralized NameNode with a fully symmetric, distributed architecture — and how that change ripples through metadata, data protection, and the HDFS protocol layer our Spark clients actually talk to.**

## Goals
- Understand OneFS's symmetric architecture and why it makes traditional "data locality" obsolete.
- Learn how OneFS tracks billions of objects without a centralized, RAM-based NameNode (Inodes, LINs, B-Trees).
- Understand OneFS's data protection model (Forward Error Correction / erasure coding) and how it compares to HDFS's 3x replication.
- Learn how the Job Engine keeps a cluster self-healing and balanced (FlexProtect, AutoBalance, SmartDedupe, SmartPools).
- Understand how OneFS manages identity, security, and quotas across multiple protocols (HDFS, NFS, SMB).
- Learn how clients connect to OneFS and how the HDFS protocol is translated at the presentation layer (SmartConnect, Access Zones).

:warning: **Note:**
- This onboarding contains a lot of material — not all of it is mandatory. Use the topics below to gauge where to focus, and manage your time accordingly.
- This is a self-study topic; independence and time management matter.
- Focus on grasping the full picture of each concept; if you can't explain it, you haven't learned it.
- When in doubt, consult your mentor about what to study.
- **Only if AI was allowed**: AI chat bots are useful for quizzing yourself and fact-checking, but they can be mistaken — ask them to cite Dell documentation wherever possible and to list a bibliography of the sources used.

### ⏳ Timeline
Estimated Duration: 3 Days
- Day 1: Foundation (hardware & architecture) and the logic of storage (metadata & layout).
- Day 2: Data protection (FEC & resilience) and storage efficiency (the Job Engine).
- Day 3: Identity, security & quotas, and connectivity (SmartConnect & the HDFS protocol).

### 📚 Resources
Start here, then search for anything the questions below don't fully answer:
- [Dell InfoHub – Product Documentation](https://infohub.delltechnologies.com/en-sg/t/product-documentation/) – primary documentation hub (non-PDF).
- [Nick Trimbee's Technical Blog](https://infohub.delltechnologies.com/en-us/author/c50944a4-9f36-4bf7-ac51-f69af379ad37/Nick-Trimbee/) – shortened, engineering-focused deep dives from a lead OneFS engineer.

## Core Concepts

Consider the following questions, grouped by area, to cover the major OneFS topics:

### 1. The Foundation: Hardware & Architecture
OneFS uses a symmetric architecture: every node is identical, and there is no dedicated NameNode.

1. **Symmetric Architecture:** How does OneFS's symmetric, "everything is everywhere" design differ from HDFS's NameNode/DataNode split? Why does this make traditional "data locality" obsolete? You don't need to dive deep into the back-end InfiniBand/Ethernet fabric itself — just understand the concept and the role it plays.
2. **Quorum & Group State:** In a 10-node cluster, what is the minimum number of nodes required to maintain a **Write Quorum** ($\lfloor N/2 \rfloor + 1$)? If the cluster splits into two 5-node partitions due to a back-end switch failure, what state does the file system enter?

### 1. The Foundation: Hardware & Architecture - Answer
1. **Symmetric Architecture:** 
- OneFS's design symetricly with no single point of failure because every node runs operation system which performs the same roles. Any-to-any failover. In contrast to hdfs, master slave architecture with NameNode as master, which stores the metadata of the data, the namenode it the single points of failure which coordinates, read write and block locations.
- Tradinional "data locality" is obsolute. When a file written to the oneFS its sepereted to strips in different nodes with parity blocks. No single node holds the entire file.

2. **Quorum & Group State:**
- In a 10-node cluster, the minimum number of nodes required to maintain a Write quorum - 6. 10/2 + 1.
- If cluster splits into two partitions, only one side can keep writing to prevent "split brain". In case of 5/5 split, non of the sides has a majority, so both halves become read-only.


### 2. The Logic of Storage: Metadata & Layout
Without a centralized RAM-based NameNode, OneFS still needs to track billions of objects.

1. **Inodes & LINs:** What is a **LIN (Logical Inode Number)**, and how do static/dynamic inode structures and B-Trees (the Metatree and LIN Tree) replace the HDFS `FsImage`? If you move a file between directories, does its LIN change, and how does that affect B-Tree lookups?
2. **Data Inlining:** What is Data Inlining, and why is it an optimization for small files (<128KB)? If a file is 8KB and the cluster uses 8KB inodes, how many disk I/O operations are required to read its data and metadata, compared to a 256KB file?

### 2. The Logic of Storage: Metadata & Layout - Answers
1. **Inodes & LINs:** What is a **LIN (Logical Inode Number)**
- LIN (logical inode number) - A LIN is a unique 64-bit number that is specific to each file and directory in the file system tree. Identifying the number of LINs is one way to identify the number of files and directories. The LIN is the logical identity. There is exactly one per file. Inodes are the physical copies on drives. Each inode is one mirror of a file's LIN, and the number of mirrors depends on protection level.
- static/dynamic inode structures and B-trees vs HDFS `FsImage` - FSImage is a persistent snapshot of an HDFS cluster's entire file Inodes are the physical copies on drives. In contrast to oneFS which spreads the metadata across every node's drives, in the same pool as the data and protected the same way. The LIN present its file the whole life. The LIN tree has static area with owner and size. And dynamic area connects to the b-trees, stores the ACLs and protection policy and the root of the next b-tree. The static area is optimized for speed, the dynamic area for flexibility.
- Whan happened when moving a file between directories - If the source and destination are both under the same /ifs, a move is a metadata-only operation. No file data is copied. Only directory entries change. The LIN stays the same. So moving a 1 TB file takes about as long as moving a 1 KB file.

2. **Data Inlining:**
- Data inlining - Data inlining explicitly avoids allocation during write operations since small files do not require any data or protection blocks for their storage. Instead, the file content is stored directly in unused space within the file’s inode. or inline inodes, the metatree is no longer required, so data is stored directly in this area instead
- file of less the 8KB in case its enough to be inlined - 1 disk I/O. Reads directly from the inode which stores the data.
file of 8KB (not inlined) - 2 disk I/Os. Reads the inode to get the address, then read one 8KB data block.
256KB file - about 3 disk I/0s, one for the inode, 2 for the stripes units of data.
http://www.unstructureddatatips.com/onefs-small-file-data-inlining/


### 3. Data Protection: FEC & Resilience
OneFS replaces HDFS's 3x replication with Forward Error Correction (erasure coding).

1. **FEC & Stripe Width:** How does $N+M$ Forward Error Correction protection work, and why do larger clusters achieve higher usable capacity (80%+) from it? Why does a `+2n` protection policy cost ~50% overhead on a 4-node cluster but only ~11% on a 20-node cluster?
2. **The Write Path:** What are **Neighborhoods** and **Protection Partners**, and how do they manage fault domains in large clusters? When an HDFS client receives a write "ACK" from an Isilon node, where is the data physically located at that moment — RAM, local Journal, remote Journal, or disk? What roles do the Initiator and Participant nodes play?

### 3. Data Protection: FEC & Resilience - Answers

1. **FEC & Stripe Width:**
- FEC, forward error correction protection - OneFS splits files into 128 KB stripe units and spreads data and parity blocks across multiple nodes and drives rather than locking them into fixed RAID groups. Parity uses a Reed-Solomon N+M model, where N is the stripe width (data nodes/units) and M is the number of error-correcting code (FEC/parity) blocks.
- Larger clusters achieve higher usable capacity because the parity cost M depends only on how many failures you want to survive. It doesn't depend on how wide the stripe is. So the more data units you spread that fixed parity over, the smaller its share. That's the whole reason.
- A `+2n` protection policy cost is ~50% overhead on a 4-node cluster but only ~11% on a 20-node cluster. overhead = part of disk that holds protection data. Parity is a fixed cost, `+2n` meaning 2 parity units per stripe, what changed is how many data units share that cost - that parity. 

2. **The Write Path:** What are **Neighborhoods** and **Protection Partners**
- A neighborhood is a fault domain inside a node pool. It's a group of nodes that OneFS treats as a unit when deciding where a file's data and parity go. A node pool that gets large is split into smaller groups of nodes to improve reliability. A neighborhood usually contains several disk pools and never extends beyond its node pool.
- Protection Partners - is the idea of keaping a live copy of the partner's node file system journal.
- The initiator - when a client connects to a node to write a file is talking a node which becomes the initiator, that node coordinates the whole write. Files are broken into smaller logical chunks called stripes before being
written to the bottom half or Participant of a node (disk).
- Managing fault domains in large clusters - 
- The data after ACK from hdfs client is in the remote journal of the participant nodes. Not on the disk yet.


### 4. Storage Efficiency & the Job Engine
Background jobs keep the cluster self-healing and balanced without manual intervention.

1. **Job Engine & FlexProtect:** What does the Job Engine do, and how do impact policies let background jobs throttle themselves? If you add a single node to a healthy cluster, which process redistributes the data — and does this happen at the block or file level?
2. **AutoBalance & SmartDedupe:** How does AutoBalance rebalance data across nodes as they're added? When SmartDedupe finds a duplicate block and moves it to a **Shadow Store**, what happens to that block if the original file is later deleted — does the space return to the cluster immediately?
3. **SmartPools & Caching:** How do File Pool Policies let SmartPools move data between SSD and HDD tiers? What's the difference between L2 (Global) cache and L3 (SmartFlash) cache, and which one matters more for accelerating HDFS metadata lookups?

### 4. Storage Efficiency & the Job Engine - Answers
1. **Job Engine & FlexProtect:**
- job engine responsible for taking care of the health and maintenance of the cluster itself which runs across the entire cluster.
- The impact policy has smartThrottling. This is an intelligent impact control mechanism for the job engine that automatically adjusts the job engine resource usage to maintain client protocol latencies within specified thresholds.
The job engine allows up to three jobs to be run simultaneously.
- The job engine runs MultiScan when single node joins the cluster (AutoBalance + Collect). Selection is per file. The job walks the files (by LIN in AutoBalanceLin) and picks which ones to restripe.
2. **AutoBalance & SmartDedupe:**
- AutoBlanace performs two operations - File-level rebalancing, Full-array rebalancing. For file-level rebalancing, AutoBalance evenly spreads data across the cluster’s nodes to achieve balance within a particular file. With full-array rebalancing, AutoBalance moves data between nodes to achieve an overall cluster balance.
- The space doesnt return to the cluster immidiately it deleted by another job - ShadowStoreDelete which Frees unreferenced blocks and gives the space back to the cluster.
3. **SmartPools & Caching:**
- SmartPools - Runs and moves data between the tiers of nodes within the same cluster.
- Moving data between tiers happens by policies with priority. The file pool policies are filter rules by path, name, size or file age.
- L1 is RAM on the node that owns the data and shared with whole the cluster. L3 is SSD on the same node, holds blocks that L2 has pushed out of RAM.
- L3 matters for acceleration HDFS metadata, because the metadata is heavy and outgrows the L2 RAM capacity but the ssd is also much faster the the hdd.


### 5. Identity, Security & Quotas
OneFS is a multi-protocol environment (HDFS, NFS, SMB) that must reconcile different identity models.

1. **Identity Management:** A user writes a file via NFS using `UID 501`. A Spark job later reads that file via HDFS using the Kerberos principal `user@REALM`. What OneFS component is responsible for proving these are the same identity?
2. **Smart Quotas:** How does OneFS track **Quota Domains** and enforce quotas without a central NameNode checking every write? What's are the types of Quotas?

### 5. Identity, Security & Quotas
1. **Identity Management:**
- Identity management is the process of associating memberships with a user. Once the identity is confirmed, OneFS
identifies the user and checks for the access that the user has. Managing the identity typically takes place through Active
Directory or LDAP but could also be through the OneFS local for file providers. after applying any mapping rules, OneFS turns the list of identities into a final access token.
2. **Smart Quotas:**
- By the QDB - quota database.
- types of quotas
   - None - No enforcement. The quota is accounting only.
   - Hard - A limit that cannot be exceeded. Disable writes.
   - Soft - A limit that can be exceeded until a grace period has
expired. Writes blocked with the grace-period expires
   - Advisory - An informal limit that can be exceeded. Reaching an advisory quota threshold does not prevent data writes.

### 6. Connectivity & the HDFS Protocol
This is the layer our Spark/Hadoop clients actually interact with.

1. **SmartConnect:** You are connnecting to a SmartConnect zone named `hdfs.datalake.com`, what components do you pass in order to get the node you read a file from?
2. **HDFS Translation & Access Zones:** Since OneFS has no fixed-size "blocks" in the traditional 128MB HDFS sense, how does it respond to an HDFS `getBlockLocations` request? 

### 🔄 Alternatives
Assignment: You are required to research and write a comparative analysis between OneFS (Isilon/PowerScale) and an industry alternative (e.g. traditional HDFS, NetApp, or another scale-out NAS/object platform).
- Deliverable: A written summary (minimum 1 or 2 sentences).
- Focus: Compare performance, architecture, and specific "pain points" this tool solves compared to legacy systems or competitors.
- Goal: You must be able to justify why the department uses this tool for our specific environment.

### 🎯 User Story & Scenario
Assignment: Based on your research and understanding of the department's pipeline, define a concrete Use Case for this technology.
- Deliverable: A written summary example/story (two paragraphs approx.).
- Requirement: Describe a real-world scenario (e.g., a specific client requirement) where this technology is the optimal solution.
- Data Flow: Map out the data flow and explain how this tool integrates with other components in the Data Pipeline.

## Wrapping Up :trophy:
Review your answers with your mentor and discuss any unclear points. Relate these concepts back to how our Spark and Hadoop clients actually read and write data day-to-day.

## Action Items
- Note topics you want to investigate further.
- Prepare questions for the mentor Q&A session.
- Keep a short bibliography of the sources you used — it makes fact-checking with your mentor much faster.

## Recommended Resources

**Foundation & Architecture**
- [OneFS Technical Overview](https://www.delltechnologies.com/asset/en-us/products/storage/industry-market/h10719-wp-powerscale-onefs-technical-overview.pdf) – the primary source for the symmetric architecture.
- [Cluster Composition, Quorum & Group State](https://www.delltechnologies.com/asset/en-us/products/storage/industry-market/h17364-wp-powerscale-onefs-group-state-quorum.pdf) – how the cluster stays consistent during failures.

**Metadata & Layout**
- [OneFS Metadata Explained](https://infohub.delltechnologies.com/en-us/p/onefs-metadata/) – inodes, B-Trees, and the LIN Table.
- [Data Inlining: Performance and Monitoring](https://infohub.delltechnologies.com/en-uk/p/onefs-data-inlining-performance-and-monitoring/) – small-file optimization internals.

**Data Protection**
- [High Availability and Data Protection](https://www.delltechnologies.com/asset/nl-nl/products/storage/industry-market/h10588-wp-powerscale-onefs-data-protection.pdf) – Reed-Solomon erasure coding and resilience.
- [The OneFS Write Process](https://infohub.delltechnologies.com/en-uk/p/onefs-writes/) – Initiator/Participant roles during a write.

**Storage Efficiency & the Job Engine**
- [OneFS Job Engine White Paper](https://www.delltechnologies.com/asset/en-us/products/storage/industry-market/h12570-wp-powerscale-onefs-job-engine.pdf) – FlexProtect, AutoBalance, and impact policies.
- [OneFS Caching Hierarchy](https://infohub.delltechnologies.com/en-uk/p/onefs-caching-hierarchy/) – L1/L2/L3 caching layers.

**Identity, Security & Quotas**
- [Multiprotocol Security Untangled](https://www.delltechnologies.com/asset/en-us/products/storage/industry-market/h13115-wp-emc-isilon-onefs-multiprotocol-security-untangled.pdf) – identity mapping across HDFS/NFS/SMB.
- [SmartQuotas Overview](https://infohub.delltechnologies.com/en-sg/l/storage-quota-management-and-provisioning-with-dell-powerscale-smartquotas-1/overview-4171/) – quota domains and advisory vs. hard quotas.

**Connectivity & the HDFS Protocol**
- [SmartConnect & Network Design](https://infohub.delltechnologies.com/en-sg/l/dell-powerscale-network-design-considerations/smartconnect-multi-ssip-3/) – DNS delegation and the SSIP.
- [OneFS HDFS Reference Guide](https://dl.dell.com/content/docu105997_PowerScale%20OneFS%209.3.0.0%20HDFS%20Reference%20Guide.pdf) – the definitive HDFS protocol translation reference.
