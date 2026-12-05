# Benchmarks

JMH benchmarks for UCanAccess. The sources live in `src/jmh/java` and are only compiled with the Maven profile
`benchmark`, so the regular build is not affected.

## Running

    mvn -Pbenchmark test-compile exec:exec -Dbench.label=my-laptop

The label names the machine or setup and becomes part of the result directory. Further properties:

- `bench.include` selects benchmarks by regular expression, e.g. `-Dbench.include=Crud` or
  `-Dbench.include=ConnectionBenchmark`. Default is all of them.
- `bench.smoke=true` runs every benchmark only once and briefly, to check that they still work. Results go to
  `target/benchmarks/smoke` instead of this directory.

A full run takes about half an hour. The test databases are created on the first run and cached in
`target/benchmarks/fixtures`.

For results worth comparing, run on an otherwise idle machine, on mains power for laptops, and compare only runs
made with the same JDK.

## Benchmarks

`ConnectionBenchmark` measures opening a connection, which loads the whole Access file into the HSQLDB mirror. It
varies the number of rows (0, 10,000, 100,000), the file format (Access 2003 and 2016) and `memory=true/false`.

`CrudBenchmark` measures single operations on a table of 10,000 customers with 20,000 orders: inserts with
auto-commit and as a batch of 1000, select by primary key, a range scan of 100 rows, update by primary key,
delete and insert in one transaction, a join, an aggregate over the whole table, and reading the table and column
metadata.

`TpcbLikeBenchmark` runs the debit/credit transaction known from TPC-B and PostgreSQL's `pgbench`: three updates,
one select and one insert, followed by a commit. The schema is scaled down to 10,000 accounts per branch and runs
with a single client. It is not an official TPC benchmark, and its figures cannot be compared with published TPC
results.

Every commit also writes the changes to the Access file through Jackcess, so the write benchmarks measure both
HSQLDB and Jackcess.

## Results

Each run creates a directory `results/<date>_<label>_<version>` with two files:

- `jmh.json` in the plain JMH format, which can be viewed and compared at https://jmh.morethan.io
- `environment.json` with the UCanAccess version and commit, HSQLDB and Jackcess versions, JDK, operating system,
  CPU model, number of logical processors and total memory. The host name is not recorded.
