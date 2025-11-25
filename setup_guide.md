# Virtual Environment Setup Guide

This guide explains how to set up and use the virtual environment for the Fintech ETL Pipeline.

## Quick Start

1. **Run the startup script** (recommended):
   ```bash
   chmod +x startup.sh
   ./startup.sh
   ```

2. **Activate the virtual environment**:
   ```bash
   source venv/bin/activate
   ```

3. **Verify installation**:
   ```bash
   python check_requirements.py
   ```

## Manual Setup

If you prefer to set up the virtual environment manually:

1. **Create virtual environment**:
   ```bash
   python3 -m venv venv
   ```

2. **Activate virtual environment**:
   ```bash
   source venv/bin/activate
   ```

3. **Upgrade pip**:
   ```bash
   pip install --upgrade pip
   ```

4. **Install dependencies**:
   ```bash
   pip install -r requirements.txt
   ```

5. **Start Docker services**:
   ```bash
   docker-compose up -d
   ```

## Using the Virtual Environment

Once the virtual environment is set up:

1. **Activate it**:
   ```bash
   source venv/bin/activate
   ```

2. **Run any Python script**:
   ```bash
   python streaming/producers/transaction_generator.py
   python batch/prefect_flows/daily_aggregate.py
   python test_setup.py
   ```

3. **Deactivate when done**:
   ```bash
   deactivate
   ```

## Makefile Commands

The project includes a Makefile with helpful commands:

```bash
make setup     # Run full setup (create venv, install deps, start services)
make venv      # Create virtual environment
make start     # Start Docker services
make stop      # Stop Docker services
make test      # Run tests
```

## Troubleshooting

### Permission denied errors
If you get permission denied errors when running scripts:
```bash
chmod +x *.sh
```

### Package installation issues
If you encounter issues installing packages, make sure you've activated the virtual environment:
```bash
source venv/bin/activate
pip install -r requirements.txt
```

### Docker permission issues
If you get Docker permission errors, you may need to add your user to the docker group:
```bash
sudo usermod -aG docker $USER
# Log out and back in for changes to take effect
```

## Virtual Environment Benefits

Using a virtual environment provides several benefits:

1. **Isolation**: Packages installed in the virtual environment don't affect your system Python
2. **Reproducibility**: Ensures consistent package versions across different environments
3. **Easy cleanup**: Delete the `venv` folder to completely remove all dependencies
4. **Version control**: Different projects can use different versions of the same package

## Next Steps

After setting up the virtual environment:

1. Start the Docker services: `docker-compose up -d`
2. Run the transaction generator: `python streaming/producers/transaction_generator.py`
3. Start the stream processors in separate terminals
4. Access the dashboards at the URLs provided in the README