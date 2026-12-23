# SBDL PySpark Project

An end-to-end Apache Spark data engineering project built with **PySpark** and **Python**. It is structured for developing, testing, and logging Spark-based Data Lake (SBDL) pipelines locally and deploying them seamlessly across environments (`LOCAL`, `QA`, `PROD`) via **Jenkins CI/CD pipelines** onto **Azure Virtual Machines**.

---

## Table of Contents
- [Overview](#overview)
- [Technical Stack & Detailed Usage](#technical-stack--detailed-usage)
- [Architecture & Workflow](#architecture--workflow)
- [Skills Demonstrated](#skills-demonstrated)
- [Project Structure](#project-structure)
- [Create the Code Files](#create-the-code-files)
- [Prerequisites](#prerequisites)
- [Local Environment Setup](#local-environment-setup)
- [Git Branching Strategy](#git-branching-strategy)
- [CI/CD Pipeline & Deployment (Jenkins → Azure VM)](#cicd-pipeline--deployment-jenkins--azure-vm)
- [Running the Application](#running-the-application)
- [Running Tests](#running-tests)
- [Configuration & Environment Variables](#configuration--environment-variables)
- [Windows Setup Notes](#windows-setup-notes)
- [Security & Git Best Practices](#security--git-best-practices)
<!-- - [Future Enhancements](#future-enhancements) -->

---

## Overview

This repository provides a modular PySpark foundation designed to:
- Initialize environment-aware `SparkSession` instances (`LOCAL`, `QA`, `PROD`).
- Integrate structured **Log4j** logging from PySpark's JVM directly inside Python.
- Support isolated local development using a dedicated Python virtual environment (`.venv`).
- Enable automated unit testing with **pytest** using session-scoped Spark fixtures.
- Automate builds, testing, dependency/JAR installation, and deployments to **Azure Virtual Machines** using **Jenkins** and a structured Git branching strategy.

---
## Architecture & Workflow
```text
Local Dev (IntelliJ IDEA + Python 3.10 .venv + PySpark 3.5.0)
        │
        ▼  (Unit Testing with pytest)
Git & GitHub (feature/* → develop/qa → main)
        │
        ▼  (Webhook / Automated Trigger)
Jenkins CI/CD Pipeline
  ├── Checkout & Validation
  ├── Python venv & Dependency Setup
  ├── External JARs Installation (Kafka / Azure / JDBC)
  └── Automated pytest Suite
        │
        ▼  (Artifact Transfer & Remote Execution)
Azure Virtual Machine (QA / PROD)
  └── spark-submit sbdl_main.py <env> <load_date>
```

## Technical Stack & Detailed Usage
Below is a detailed breakdown of every technology, library, and tool used in this project and exactly how it is utilized:

| Technology / Tool | Version / Spec | Usage in This Project |
| :--- | :--- | :--- |
| **Python** | `3.10` | Core programming language used to write the pipeline entry point (`sbdl_main.py`), reusable utility modules (`lib/`), and automated test suites. Managed inside a dedicated `.venv` virtual environment to isolate project dependencies. |
| **Apache Spark / PySpark** | `3.5.0` | Distributed data processing engine powering the SBDL pipeline. Used to create and manage environment-specific `SparkSession` instances (`LOCAL`, `QA`, `PROD`) with Hive support disabled/enabled in conf file of project.(`.enableHiveSupport()`). |
| **Apache Log4j (via Py4J)** | Built-in JVM | Structured enterprise logging integrated and enabled through PySpark's JVM method/bridge (`spark._jvm.org.apache.log4j`). Wrapped in a custom Python `log4j` class inside `lib/logger.py` to support `info`, `warn`, `error`, and `debug` log levels. |
| **pytest** | Latest | Automated testing framework used in `test_pytest_sbdl.py`. Uses a `@pytest.fixture(scope='session')` decorator to share a single local `SparkSession` across tests, avoiding repeated Spark startup overhead. |
| **IntelliJ IDEA** | `2025.x` (Python plugin) | Primary IDE for local development, SDK/virtual environment management, run configuration parameterization (`local 2022-08-22`), and integrated `pytest` execution. |
| **Jenkins** | CI/CD Server | Automates the continuous integration and deployment pipeline. Handles Git checkout, Python environment provisioning, external JAR installation, automated `pytest` execution, artifact packaging, and remote deployment to Azure VMs. |
| **Azure Virtual Machines** | Cloud Compute | Target hosting infrastructure for `QA` and `PROD` environments. Configured with Java JDK, Python 3.10, Apache Spark runtime, and required connector JARs to execute `spark-submit` jobs. |
| **External JARs & Connectors** | Maven / Local JARs | Java libraries (e.g., Kafka, Azure Storage/WASBS/ABFS, JDBC connectors) installed on the Azure VM or passed via `spark-submit --jars` / `--packages` to enable seamless cloud and streaming integrations without missing class errors. |
| **Git & GitHub** | Version Control | Source code management enforcing a structured branching strategy (`feature/*` → `develop/qa` → `main`), pull request workflows, and `.gitignore` rules to protect secrets and local artifacts (artifacts meaning any files, outputs, or deliverables created during the planning, building, testing, or deploying of a program). |
| **Windows PowerShell** | Local OS Shell | Used for managing the local Python 3.10 virtual environment (`py -3.10 -m venv .venv`), activating `.venv`, installing packages via `pip`, and running Git security scans. |

| Component | Version / Tool |
| :--- | :--- |
| **Language** | Python 3.10 |
| **Processing Engine** | Apache Spark / PySpark 3.5.0 |
| **Testing Framework** | pytest |
| **Logging** | Apache Log4j (via Py4J JVM bridge) |
| **CI/CD & DevOps** | Jenkins Pipelines (`Jenkinsfile`) |
| **Cloud Infrastructure** | Azure Virtual Machines (Linux / Windows) |
| **Version Control** | Git & GitHub |
| **IDE** | IntelliJ IDEA |

## Skills Demonstrated
  - **PySpark & Big Data Engineering:** Building modular, environment-aware Spark applications (LOCAL, QA, PROD), managing SparkSession configurations, enabling Hive support, and bridging Python with JVM-based libraries (Py4J / Log4j).
  - **Software Engineering & Modular Design:** Structuring clean Python packages (lib/__init__.py, lib/utils.py, lib/logger.py), isolating dependencies with virtual environments, and debugging scope/naming conflicts (e.g., variable shadowing in log4j).
  - **Automated Testing (TDD / QA):** Writing reusable pytest fixtures with session scoping, avoiding circular fixture dependencies, and validating Spark runtime compatibility (3.5.0).
  - **CI/CD & DevOps Automation:** Designing Jenkins pipelines for automated checkout, dependency management, JAR provisioning, test execution, and remote deployment.
  - **Cloud Infrastructure (Azure):** Deploying and running Spark workloads on Azure Virtual Machines, managing environment variables (JAVA_HOME, SPARK_HOME, PYSPARK_PYTHON, PYSPARK_DRIVER_PYTHON), and configuring runtime JAR dependencies.
  - **Git Workflow & Repository Security:** Implementing multi-branch promotion strategies, configuring .gitignore for public repositories, scanning tracked files for leaked secrets, and handling secret management via Jenkins Credentials.
  - **Cross-Platform Troubleshooting:** Resolving Windows-specific PySpark issues (missing python3 lookup, path spaces, broken virtualenvs after directory renames, and PowerShell execution policies).
---

## Project Structure

```text
sbdl-pyspark-project/
├── lib/
│   ├── __init__.py          # Marks lib as a Python package
│   ├── logger.py            # Custom Log4j wrapper class (Py4J JVM bridge)
│   └── utils.py             # SparkSession builder & environment utilities
├── sbdl_main.py             # Main entry point for the SBDL pipeline
├── log4j.properties         # Log4j configuration referenced by lib/utils.py
├── test_pytest_sbdl.py      # Pytest suite with session-scoped Spark fixture
├── .gitignore               # Excludes .venv, IDE files, logs, and caches
└── README.md                # Project documentation
```
--

## Create the Code Files
### 1. `lib/__init__.py`
Leave this file completely empty. Its presence tells Python to treat lib/ as a package so you can import from lib import utils and from lib.logger import log4j. In Python, __init__.py is a special file placed inside a directory to mark it as a regular Python package and execute initialization code when that package is imported. It tells Python and development tools that a folder contains importable modules, preventing ordinary folders (like one named string) from accidentally shadowing standard library modules. Any code inside __init__.py runs automatically the first time the package is imported, making it useful for loading configurations or defining package-level variables like __version__.

### 2. `lib/utils.py`
Creates and returns a SparkSession configured for LOCAL (with local[2], loopback host/bind address, Hive support, and Log4j config) or non-local environments (QA / PROD).
```Python
from pyspark.sql import SparkSession


def get_spark_session(env):
    """
    Creates and returns a SparkSession based on the environment.
    """
    if env == "LOCAL":
        return SparkSession.builder \
            .appName("sbdl-local") \
            .master("local[2]") \
            .enableHiveSupport() \
            .config("spark.driver.host", "127.0.0.1") \
            .config("spark.driver.bindAddress", "127.0.0.1") \
            .config("spark.driver.extraJavaOptions", "-Dlog4j.configuration=file:log4j.properties") \
            .getOrCreate()
    else:
        return SparkSession.builder \
            .enableHiveSupport() \
            .getOrCreate()
```

### 3. `lib/logger.py`
Wraps Apache Log4j from PySpark's JVM bridge (spark._jvm.org.apache.log4j) so Python code can emit structured JVM logs.
```Python
class log4j(object):
    def __init__(self, spark):
        """
        :param spark: SparkSession instance
        """
        jvm_log4j = spark._jvm.org.apache.log4j
        self.logger = jvm_log4j.LogManager.getLogger("sbdl")

    def warn(self, message):
        self.logger.warn(message)

    def info(self, message):
        self.logger.info(message)

    def error(self, message):
        self.logger.error(message)

    def debug(self, message):
        self.logger.debug(message)
```
Important: The local variable is named jvm_log4j instead of log4j to prevent variable name shadowing with class log4j.

### 4. `sbdl_main.py`
Main entry point for the pipeline. Sets PYSPARK_PYTHON and PYSPARK_DRIVER_PYTHON to sys.executable before starting Spark, reads <env> and <load_date> from CLI arguments or project configurations that you passed before running the module, initializes the SparkSession, and logs status using log4j.
```Python
import os
import sys

# Tell PySpark to explicitly use the active virtualenv python.exe
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from lib import utils
from lib.logger import log4j

if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: sbdl {local,qa,prod} {load date} : Arguments are missing")
        sys.exit(-1)

    job_run_env = sys.argv[1].upper()
    load_date = sys.argv[2]

    spark = utils.get_spark_session(job_run_env)
    logger = log4j(spark)

    logger.info("Finished creating spark session")
```

### 5. `test_pytest_sbdl.py`
Pytest suite using a session-scoped fixture to share one SparkSession across tests and verify the installed PySpark version (3.5.0).
```Python
import pytest

from lib.utils import get_spark_session


@pytest.fixture(scope='session')
def spark():
    """
    Creates a single SparkSession instance for the entire test session.
    :return: SparkSession
    """
    return get_spark_session("LOCAL")


def test_blank_test(spark):
    """
    Tests the Spark session version.
    :return: None
    """
    print(spark.version)
    assert spark.version == "3.5.0"
```

### 6. `.gitignore`
Prevents committing virtual environments, IDE settings, caches, and runtime artifacts to GitHub.
```PlainText
.venv/
venv/
__pycache__/
*.pyc
.idea/
logs/
spark-warehouse/
metastore_db/
```
### 7. `log4j.properties`
Place this file in the **root** of `sbdl-pyspark-project/` (right next to `sbdl_main.py`) so that `-Dlog4j.configuration=file:log4j.properties` in `lib/utils.py` can locate it.

It keeps noisy Spark/PySpark internal logs at `WARN` level while allowing your custom `sbdl` application logs (from `lib/logger.py`) to print at `INFO` level to the console.

```properties
# Set root logger level to WARN to reduce Spark verbosity
log4j.rootCategory=WARN, console

# Console appender configuration
log4j.appender.console=org.apache.log4j.ConsoleAppender
log4j.appender.console.target=System.err
log4j.appender.console.layout=org.apache.log4j.PatternLayout
log4j.appender.console.layout.ConversionPattern=%d{yy/MM/dd HH:mm:ss} %p %c{1}: %m%n

# Silence noisy Spark/Jetty/Hive/Parquet warnings if desired
log4j.logger.org.apache.spark.repl.Main=WARN
log4j.logger.org.sparkproject.jetty=WARN
log4j.logger.org.apache.spark.repl.SparkIMain$exprTyper=INFO
log4j.logger.org.apache.spark.repl.SparkILoop$SparkILoopInterpreter=INFO
log4j.logger.org.apache.parquet=ERROR
log4j.logger.parquet=ERROR
log4j.logger.org.apache.hadoop.hive.metastore.RetryingHMSHandler=FATAL
log4j.logger.org.apache.hadoop.hive.ql.exec.FunctionRegistry=ERROR

# Custom logger for your SBDL application (matches getLogger("sbdl") in lib/logger.py)
log4j.logger.sbdl=INFO, console
log4j.additivity.sbdl=false
```

Note: Setting log4j.additivity.sbdl=false prevents your sbdl log messages from printing twice (once from the sbdl logger and once from the root logger).

--
## Prerequisites
### **Local Development**
- Python 3.10 installed on your machine
- Java JDK (JDK 8, 11, or 17 — required by Apache Spark / PySpark)
- Git installed and configured
- IntelliJ IDEA (with Python plugin and PySpark) or any preferred Python IDE

### **CI/CD & Azure VM Deployment**
- Azure Virtual Machine provisioned with:
  - SSH / WinRM access configured for Jenkins deployment
  - Python 3.10 and pip / venv installed
  - Java JDK installed with JAVA_HOME configured
  - Apache Spark runtime and SPARK_HOME configured (if running via spark-submit)
  - Network/firewall rules allowing Jenkins to connect and push build artifacts
  - Required JARs & Connectors (e.g., Kafka, Azure Storage/WASBS/ABFS, JDBC drivers) available via Maven coordinates (--packages) or installed in Spark's jars/ directory on the Azure VM
- Jenkins server with Git and Pipeline plugins configured

--
## Local Environment Setup
**1. Clone the repository:**
  ```bash
  git clone [https://github.com/vinaysinghverma07/sbdl-pyspark-project.git](https://github.com/vinaysinghverma07/sbdl-pyspark-project.git)
  cd sbdl-pyspark-project
  ```
**2. Create a dedicated virtual environment:**
  ```Windows (PowerShell)
  py -3.10 -m venv .venv
  ``` 
  ```Bash
  # macOS / Linux
  python3.10 -m venv .venv 
  ```
**3. Activate the virtual environment:**
  ```Windows (PowerShell)
  .\.venv\Scripts\Activate.ps1
  (If PowerShell blocks script execution, run Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope Process first.)
  ```
  ```Bash
  # macOS / Linux
  source .venv/bin/activate 
  ```
**4. Install dependencies:**
```Bash
pip install pyspark==3.5.0 pytest
(Or pip install -r requirements.txt if a requirements file is present.)
```  

**5. Configure IntelliJ IDEA (optional):**
  - Press Ctrl + Alt + Shift + S (File → Project Structure...).
  - Under SDKs, click + → Add Python Interpreter → Select existing → Virtualenv.
  - Select .venv\Scripts\python.exe (Windows) or .venv/bin/python (macOS/Linux).
  - Assign this interpreter to both Project SDK and Module SDK. 

## Git Branching Strategy
This project follows a structured branching strategy to keep deployments controlled across environments:
| Branch | Purpose | Target Environment | Triggered Pipeline Action |
| :--- | :--- | :--- | :--- |
| `release` | Active feature development and bug fixes |  | Run local unit tests & create Pull Request (PR) |
| `qa` | Integration and testing branch | QA | Jenkins runs `pytest`, builds artifacts, and deploys to QA Azure VM |
| `main` | Stable, production-ready code | PROD | Jenkins runs full checks, packages code/dependencies, and deploys to Prod Azure VM |

### Workflow:
  - Create a feature branch from develop: git checkout -b feature/<feature-name>.
  - Develop and verify locally with pytest.
  - Open a Pull Request into develop (triggers QA validation).
  - After QA sign-off, merge develop into main to trigger production deployment.

### CI/CD Pipeline & Deployment (Jenkins → Azure VM)
Deployments are automated via Jenkins Pipelines targeting Azure Virtual Machines. The pipeline handles code checkout, environment setup, dependency/JAR installation, testing, and execution.

### Pipeline Stages
  - Checkout: Pulls the latest code from the corresponding Git branch (develop or main).
  - Environment & Python Setup: Sets up/activates the Python 3.10 virtual environment on the Azure VM (or agent) and installs Python dependencies (pip install -r requirements.txt / pyspark==3.5.0 pytest).
  - JAR & Spark Dependency Installation: Installs or copies all required external JAR files (such as Kafka, Azure Blob/ADLS, or database connector JARs) into the VM's Spark jars/ folder or passes them via spark-submit --jars / --packages so the job runs cleanly without missing class errors.
  - Automated Testing: Executes pytest to verify the Spark session initialization and pipeline logic before deployment.
  - Deploy to Azure VM: Transfers the packaged application (sbdl_main.py, lib/, and environment-specific configs) to the target Azure Virtual Machine.
  - Job Execution: Triggers the SBDL pipeline on the Azure VM with the appropriate environment (qa or prod) and load date.

### Example Execution on Azure VM (spark-submit):
```Bash

spark-submit \
  --master local[*] \
  --jars /path/to/jars/* \
  sbdl_main.py Local 2022-08-22
```

### Running the Application
Run sbdl_main.py with two required arguments: <env> and <load_date>.
```Bash python sbdl_main.py <env> <load_date>```

### Example (Local environment):
```Bash python sbdl_main.py local 2022-08-22```

Supported arguments:
  - <env>: Target execution environment (local, qa, or prod)
  - <load_date>: Processing date in YYYY-MM-DD format
In IntelliJ IDEA, you can configure these under Run → Edit Configurations... → Script parameters:
```Plain Text local 2022-08-22```

## Running Tests
Run the pytest suite from the project root:
```Bash pytest test_pytest_sbdl.py```

The test suite uses a session-scoped spark fixture to initialize a single local SparkSession instance (utils.get_spark_session("LOCAL")) shared across tests.

## Configuration & Environment Variables
To ensure PySpark uses your active virtual environment's Python executable (especially on Windows), sbdl_main.py sets:
```Python
import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
```
In lib/utils.py, local sessions run with:
  - Master URL: local[2]
  - Host / Bind Address: 127.0.0.1
  - Hive support enabled (.enableHiveSupport())

--
## Windows Setup Notes
  - Missing python3 warning: PySpark looks for python3 by default on startup, whereas Windows uses python.exe. Setting PYSPARK_PYTHON and PYSPARK_DRIVER_PYTHON to sys.executable resolves this.
  - Directory naming: Avoid spaces and special characters in parent directory paths where possible, as Spark/Hadoop tools on Windows can be sensitive to path formatting.
  - Moving a .venv: Virtual environments on Windows contain hardcoded absolute paths. If you rename or move the project folder, recreate .venv and reattach it in your IDE.

--
## Security & Git Best Practices
This is a public repository. Never commit sensitive or local files, including:
  - Environment files (.env, *.conf with real credentials)
  - Kafka SASL passwords, Azure storage keys, VM SSH keys, or Databricks access tokens
  - Certificates or key files (*.pem, *.key, *.jks)
  - Local virtual environments (.venv/, venv/), IDE folders (.idea/), caches (__pycache__/), or runtime artifacts (logs/, spark-warehouse/, metastore_db/)

Use Jenkins Credentials for storing Azure VM SSH keys and environment secrets, and commit placeholder config templates (e.g., sbdl.conf.template) while keeping actual config files in .gitignore
