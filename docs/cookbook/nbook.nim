import nimibook

var book = initBookWithToc:
  entry("narrow Cookbook", "cookbook", numbered = false)
  section("Basics", "basics/index"):
    entry("Installation", "installation")
    entry("Arrays", "arrow_arrays")
    entry("Tables", "arrow_tables")
    entry("Record Batches", "record_batches")
    entry("Schemas and Fields", "schemas")
    entry("Errors and Troubleshooting", "troubleshooting")
  section("Data Types", "datatypes/index"):
    entry("Numbers, Strings and Binary", "scalar_types")
    entry("Dates, Times and Durations", "temporal_types")
    entry("Decimals", "decimal_types")
    entry("Lists, Structs and Maps", "nested_types")
    entry("Dictionaries, Run-Ends and Unions", "encoded_types")
    entry("UUIDs and Tensors", "extension_types")
  section("Reading and Writing Files", "files/index"):
    entry("Parquet", "parquet_files")
    entry("CSV", "csv_files")
    entry("JSON", "json_files")
    entry("Arrow IPC and Feather", "ipc_files")
    entry("Partitioned Datasets", "partitioned_datasets")
    entry("Filesystems and Compression", "filesystems")
  section("Working with Data", "compute/index"):
    entry("Statistics and Grouping", "grouping")
    entry("Filtering Rows", "filtering")
    entry("Expressions", "expression_dsl")
    entry("Sorting and Picking Rows", "sorting_rows")
    entry("Changing Types", "changing_types")
    entry("Arithmetic and Compute Functions", "compute_functions")
    entry("Joins", "joins")
  section("Advanced Recipes", "advanced/index"):
    entry("Parquet Metadata and Tuning", "parquet_tuning")
    entry("Query Plans with Acero", "query_plans")
    entry("Fast Element Access", "fast_access")
    entry("Sharing Data over the C Interface", "c_data_interface")
nimibookCli(book)
