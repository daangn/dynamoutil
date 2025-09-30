# Dynamoutil

> This project is forked from [daangn/dynamoutil](https://github.com/daangn/dynamoutil)

A powerful CLI tool for managing AWS DynamoDB tables with interactive mode support.

## Features

- 🔄 **Copy** - Copy data between DynamoDB tables across regions or accounts
- 💾 **Dump** - Export table data to clean JSON format
- ✏️ **Rename** - Bulk rename attributes across all table items
- ✨ **Interactive Mode** - User-friendly prompts with table selection and validation

## Installation

```sh
go install github.com/daangn/dynamoutil@latest
```

Or download from [releases](https://github.com/daangn/dynamoutil/releases).

## Quick Start

Use interactive mode for the easiest experience:

```sh
dynamoutil copy --interactive
dynamoutil dump --interactive
dynamoutil rename --interactive
```

## Usage

### Copy

Copy data between tables:

```sh
# Interactive mode
dynamoutil copy --interactive

# Direct arguments
dynamoutil copy \
  --origin-region ap-northeast-2 --origin-table source-table \
  --target-region us-east-1 --target-table destination-table

# Config file
dynamoutil copy default
```

Config file example (`.dynamoutil.yaml`):

```yaml
copy:
  - service: "default"
    origin:
      region: "ap-northeast-2"
      table: "source-table"
    target:
      region: "us-east-1"
      table: "target-table"
    billingConfig:  # Optional: for creating new tables
      billingMode: "ON_DEMAND"  # or "PROVISIONED"
      readCapacityUnits: 5
      writeCapacityUnits: 5
```

### Dump

Export table data to JSON:

```sh
# Interactive mode
dynamoutil dump --interactive

# Direct arguments
dynamoutil dump --table my-table --region ap-northeast-2 --filename output.json

# Config file
dynamoutil dump default
```

Config file example:

```yaml
dump:
  - service: "default"
    db:
      region: "ap-northeast-2"
      table: "my-table"
    output: json  # or jsonRaw
    filename: "output.json"
```

Output formats:
- `json`: Pretty-printed JSON array
- `jsonRaw`: One JSON object per line (efficient for large datasets)

### Rename

Bulk rename attributes:

```sh
# Interactive mode
dynamoutil rename --interactive

# Config file
dynamoutil rename default
```

Config file example:

```yaml
rename:
  - service: "default"
    target:
      region: "ap-northeast-2"
      table: "my-table"
    rename:
      - before: "oldName1"
        after: "newName1"
      - before: "oldName2"
        after: "newName2"
```

## Development

```sh
make setup  # Install dependencies
make build  # Build binary
make test   # Run tests
make lint   # Run linters
```

## Authors

- [@novemberde](https://github.com/novemberde)
- [@mingrammer](https://github.com/mingrammer)
- [@erickim713](https://github.com/erickim713)

## License

[Apache License](./LICENSE)