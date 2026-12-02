

\# SensorStream – OpenStack Deployment



\## Overview



This directory contains deployment preparation files for running SensorStream on an OpenStack virtual machine.



The target is a single Ubuntu 24.04 LTS instance.



The deployment runs:



\- Apache Kafka 4.4.0 in KRaft mode

\- Python 3.12 streaming consumer

\- DuckDB analytics warehouse

\- Parquet snapshots

\- Streamlit monitoring dashboard



This is a single-node demonstration deployment, not a highly available production cluster.



\## 1. Proposed OpenStack Resources



Suggested starting configuration:



| Resource | Suggested configuration |

|---|---|

| Compute | 2 vCPU |

| Memory | 4 GB RAM |

| Boot storage | 30 GB |

| Operating system | Ubuntu 24.04 LTS |

| Network | Project network with internet egress |

| Access | SSH key pair |



Actual resource availability depends on the college OpenStack administrator and project quotas.



\## 2. OpenStack Components



| OpenStack service | Usage |

|---|---|

| Nova | Hosts the Ubuntu VM |

| Neutron | Provides VM networking |

| Cinder | Optional persistent block volume |

| Swift | Optional archival object storage |



\## 3. Security Configuration



Create or select an appropriate security group.



Recommended inbound access:



| Port | Purpose | Access |

|---|---|---|

| 22 | SSH administration | Restrict to your own public IP |

| 8501 | Streamlit dashboard | Do not expose publicly; use SSH tunnel |

| 9092 | Kafka broker | Keep private |



Kafka and Streamlit are configured to listen on the VM's loopback interface.



Do not expose Kafka directly to the public internet.



\## 4. Launch the VM



Using the OpenStack Horizon dashboard:



1\. Open the Compute section.

2\. Select Instances.

3\. Click Launch Instance.

4\. Select an Ubuntu 24.04 LTS image.

5\. Select an available flavor.

6\. Choose the project network.

7\. Select an SSH key pair.

8\. Apply the restricted security group.

9\. Launch the instance.



The instance should reach ACTIVE status before continuing.



\## 5. Connect to the VM



Use the floating IP assigned by the OpenStack administrator.



Example:



```bash

ssh ubuntu@YOUR\_FLOATING\_IP

```



The SSH username may vary depending on the image.



\## 6. Download the Bootstrap Script



After this repository version has been pushed to GitHub:



```bash

curl -fsSL \\

&#x20; https://raw.githubusercontent.com/dev-bhoomi17/SensorStream/main/deploy/openstack/bootstrap.sh \\

&#x20; -o /tmp/sensorstream-bootstrap.sh

```



Run:



```bash

sudo bash /tmp/sensorstream-bootstrap.sh

```



The script installs Kafka and Python dependencies, prepares persistent local directories, initializes KRaft storage once, creates the Kafka topic and registers systemd services.



\## 7. Verify Services



Check the services:



```bash

sudo systemctl status kafka

sudo systemctl status sensorstream-consumer

sudo systemctl status sensorstream-dashboard

```



Check Kafka:



```bash

sudo journalctl -u kafka -n 30 --no-pager

```



Check the consumer:



```bash

sudo journalctl -u sensorstream-consumer -n 30 --no-pager

```



\## 8. Test Sensor Ingestion



Run a sensor simulator from the VM:



```bash

sudo -u sensorstream \\

&#x20; /opt/sensorstream/.venv/bin/python \\

&#x20; -m src.sensor\_simulator \\

&#x20; --count 12 \\

&#x20; --interval 1

```



Inspect the consumer output:



```bash

sudo journalctl -u sensorstream-consumer -f

```



\## 9. Access the Dashboard Securely



The dashboard listens on:



```text

127.0.0.1:8501

```



From your local computer, open a separate terminal:



```bash

ssh -L 8501:127.0.0.1:8501 ubuntu@YOUR\_FLOATING\_IP

```



Then open:



```text

http://localhost:8501

```



Replace the SSH username and floating IP with the values supplied by the OpenStack provider.



\## 10. Persistent Data



Application data is stored under:



```text

/opt/sensorstream/data/

```



Kafka broker data is stored under:



```text

/var/lib/sensorstream/kafka-data/

```



Logs and alerts are stored under:



```text

/opt/sensorstream/logs/

```



For persistent cloud storage, an OpenStack Cinder volume can be attached and mounted for the relevant data directories.



\## 11. Important Limitations



\- One Kafka broker is used.

\- The Kafka topic has one partition.

\- Replication factor is one.

\- DuckDB is used as a local analytical warehouse.

\- Parquet is the dashboard's read interface.

\- Dashboard access uses an SSH tunnel.

\- No multi-node high availability is configured.



OpenStack deployment must be tested against the specific image, network, flavor and permissions available in the target cloud.
