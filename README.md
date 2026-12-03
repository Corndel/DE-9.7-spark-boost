# DE-9.7-spark-boost
Spark based tools and techniques.
This repository supports the e-learning in:
* Level 5 Data Engineer (unit 9.7) and is aligned with Level 5 Data Engineer KSBs.
* Level 6 AI/ML Engineer (unit 3.3) and is aligned with Level 6 Machine Learning Engineer KSBs.


## Using the Pluralsight Azure sandbox

The lab steps are in the e-learning. These notes keep you within the sandbox limits (see [Azure cloud sandbox](https://help.pluralsight.com/hc/en-us/articles/24392988447636-Azure-cloud-sandbox)); breaking a limit can shut your sandbox down.

* **Region:** the template deploys everything to **East US**. Do not change it: the sandbox resource group may be in West US, which the sandbox does not allow.
* **Template limits:** one Synapse workspace, one Spark pool of 3 Small nodes with autoscale off, Event Hubs Basic. Do not raise these.
* **Cloud Shell:** choose Bash, then **No storage account required**, and untick **Use an existing private virtual network**. Do not mount storage (it can create an extra resource group, which the sandbox does not allow).
* **Synapse firewall:** the template does not open the workspace to the internet. Before you open Synapse Studio, go to your Synapse workspace in the Azure portal, select **Networking**, click **Add client IP**, then **Save**. Otherwise Synapse Studio shows "Client IP address not authorized".
* **Permissions:** the sandbox gives you the "Starkiller" role, which already lets Synapse read and write the data lake. You do not need to add any role assignments.
* **When you finish:** stop the producer (Ctrl+C in Cloud Shell) and stop the Spark session in the notebook (the stop button next to the session status).

Tested in a Pluralsight Azure sandbox on 3 December 2026 (Spark 3.5).
