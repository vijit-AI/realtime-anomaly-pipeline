# anomaly-pipeline — Claude Code Rules

## Conda Environment

**All Python commands, tests, and scripts for this project must run inside the `anomaly-pipeline` conda environment.**

### Creating the environment (first time only)
```bash
conda env create -f environment.yml
```

### Checking if the environment exists
```bash
conda env list | grep anomaly-pipeline
```

### Running any command
Always use `conda run` — never run Python commands outside this environment:
```bash
conda run -n anomaly-pipeline <command>
```

Examples:
```bash
# Run unit tests
conda run -n anomaly-pipeline pytest tests/unit/ -v

# Run integration tests (requires Docker Compose running)
conda run -n anomaly-pipeline pytest tests/integration/ -v -m integration

# Run a Python script
conda run -n anomaly-pipeline python producer/producer.py

# Install a new dependency
conda run -n anomaly-pipeline pip install <package>
# Then add it to environment.yml manually
```

### Updating the environment after environment.yml changes
```bash
conda env update -n anomaly-pipeline -f environment.yml --prune
```

### Removing and recreating the environment
```bash
conda env remove -n anomaly-pipeline
conda env create -f environment.yml
```

---

## Before running any test or command

1. Verify the environment exists: `conda env list | grep anomaly-pipeline`
2. If it does not exist, create it: `conda env create -f environment.yml`
3. Run the command via: `conda run -n anomaly-pipeline <command>`

---

## Project structure

- `producer/` — psutil + pynvml metric producer (runs inside Docker containers)
- `consumer/` — Kafka to PostgreSQL raw sink (runs inside Docker containers)
- `tests/unit/` — unit tests, no Docker required
- `tests/integration/` — integration tests, requires `docker compose up`
- `SLICE_1_README.md` — step-by-step guide for Slice 1
- `PRD.md` — full implementation requirements per slice
- `SPEC.md` — system architecture reference

## Docker

Application code runs inside Docker containers (Linux). The conda environment is for local development and testing only — not for running the pipeline itself.

To start the pipeline:
```bash
docker compose up --build -d
```

To stop:
```bash
docker compose down
```
