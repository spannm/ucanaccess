<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/banner/banner-dark.svg">
    <img src=".github/banner/banner.svg" width="500" alt="UCanAccess">
  </picture>
</div>

<p align="center">The modern bridge between Java and Microsoft Access</p>

<div align="center">
  <a href="https://central.sonatype.com/artifact/io.github.spannm/ucanaccess"><img src="https://img.shields.io/maven-metadata/v.svg?metadataUrl=https%3A%2F%2Frepo1.maven.org%2Fmaven2%2Fio%2Fgithub%2Fspannm%2Fucanaccess%2Fmaven-metadata.xml&label=Maven%20Central&style=flat-square" alt="Maven Central Version"></a>
  <a href="https://github.com/spannm/ucanaccess/stargazers"><img src="https://img.shields.io/github/stars/spannm/ucanaccess?logo=github&label=&logoColor=white&labelColor=555555&color=007ec6&style=flat-square" alt="GitHub Stars"></a>
  <a href="https://github.com/spannm/ucanaccess/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/spannm/ucanaccess/ci.yml?label=Build&style=flat-square" alt="GitHub Actions Workflow Status"></a>
  <a href="https://github.com/spannm/ucanaccess/actions/workflows/codeql.yml"><img src="https://img.shields.io/github/actions/workflow/status/spannm/ucanaccess/codeql.yml?label=CodeQL&style=flat-square" alt="CodeQL Workflow Status"></a>
  <a href="https://javadoc.io/doc/io.github.spannm/ucanaccess"><img src="https://javadoc.io/badge2/io.github.spannm/ucanaccess/javadoc.svg?style=flat-square" alt="Javadoc"></a>
</div>

<p style="height: 20px;">&nbsp;</p>

**UCanAccess** is an open-source pure-Java JDBC driver that gives you seamless access to Microsoft Access databases (`.mdb`, `.accdb`) without needing any native Windows libraries - R.I.P. `OdbcJdbcBridge`.

<p>
  <strong>New to UCanAccess?</strong> Check out the introduction guide on 
  <a href="https://foojay.io/today/ucanaccess-java-ms-access-jdbc-guide/">Foojay.io: UCanAccess – Java MS Access JDBC Guide</a>
</p>

## <picture><source media="(prefers-color-scheme: dark)" srcset=".github/icons/list-check-dark.svg"><img src=".github/icons/list-check.svg" height="20" alt=""></picture> Key Features

* **Pure Java Power**: Zero native dependencies. Runs anywhere Java 11+ is supported.

* **Drop-in Replacement**: Fully compatible with previous UCanAccess versions.

* **Modern Core**: Built on top of the latest **Jackcess 5.2.0** and **HSQLDB 2.7.4** for maximum stability and security.

* **Comprehensive SQL Support**: Supports SELECT, INSERT, UPDATE, DELETE, and even complex DDL operations like `ALTER TABLE`.

* **Access-like Logic**: Includes built-in Access functions (like `IIf`, `Nz`, and financial functions like `PMT` or `PV`).

* **JDBC Tools**: Works with [DBeaver](https://dbeaver.io/), [DbVisualizer](https://www.dbvis.com/), [SQuirreL SQL](http://www.squirrelsql.org/) and other JDBC clients, see [JDBC client tools](https://spannm.github.io/ucanaccess/30-jdbc-client-tools.html).

* **Security Conscious**: Regularly updated to be free of known CVEs.

<p style="height: 20px;">&nbsp;</p>

<div align="center">
  <img src="docs/images/ucanaccess-logo.svg" alt="UCanAccess Logo" width="360">
</div>

<p style="height: 20px;">&nbsp;</p>

## <picture><source media="(prefers-color-scheme: dark)" srcset=".github/icons/stack-2-dark.svg"><img src=".github/icons/stack-2.svg" height="20" alt=""></picture> Tech Stack & Requirements

* **Java Version**: 11 or higher

* **Build Tool**: [Maven](https://maven.apache.org/)

* **Main Dependencies**:

    * [Jackcess](https://github.com/spannm/jackcess/)

    * [HyperSQL Database (HSQLDB)](https://hsqldb.org/)

    * [Jackcess Encrypt](https://github.com/spannm/jackcess-encrypt/) (optional, for encrypted databases)

* **How It Works**:

    Jackcess reads and writes Access files but has no SQL engine. UCanAccess therefore loads the Access tables into
    an HSQLDB database, in memory by default, converts the Access SQL and lets HSQLDB run it. Triggers record every
    change, and writes the changes to the Access file with Jackcess on commit. For large databases, `memory=false`
    keeps the mirror on disk, and `keepMirror` saves it so later runs start without loading the Access file again.

<p style="height: 20px;">&nbsp;</p>

## <picture><source media="(prefers-color-scheme: dark)" srcset=".github/icons/package-dark.svg"><img src=".github/icons/package.svg" height="20" alt=""></picture> Installation

To use UCanAccess in your project, add the following dependency.

### Maven (`pom.xml`)

```xml
<dependency>
    <groupId>io.github.spannm</groupId>
    <artifactId>ucanaccess</artifactId>
    <version>5.5.0</version>
</dependency>
```

### Gradle (Groovy / `build.gradle`)

```groovy
implementation 'io.github.spannm:ucanaccess:5.5.0'
```

### Gradle (Kotlin DSL / `build.gradle.kts`)

```kotlin
implementation("io.github.spannm:ucanaccess:5.5.0")
```

<p style="height: 20px;">&nbsp;</p>

## <picture><source media="(prefers-color-scheme: dark)" srcset=".github/icons/arrows-exchange-dark.svg"><img src=".github/icons/arrows-exchange.svg" height="20" alt=""></picture> Migrating from `net.sf.ucanaccess`

Still on the original `net.sf.ucanaccess:ucanaccess` artifact? That project has had no release since 2020 and no longer receives security or compatibility updates. Development of UCanAccess continues here. For most projects, switching is a **drop-in change**: the JDBC driver class and connection URL stay the same, just update your dependency coordinates:

```diff
- <groupId>net.sf.ucanaccess</groupId>
+ <groupId>io.github.spannm</groupId>
  <artifactId>ucanaccess</artifactId>
- <version>5.0.1</version>
+ <version>5.5.0</version>
```

If you pass your own class with the `jackcessOpener` connection property, adapt it as well:

- implement `net.ucanaccess.jdbc.IJackcessOpenerInterface` instead of `JackcessOpenerInterface`
- Jackcess is now `io.github.spannm:jackcess` with the package `io.github.spannm.jackcess` instead of `com.healthmarketscience.jackcess`
- `DatabaseBuilder` uses fluent `with...` methods, e.g. `withReadOnly(true)` instead of `setReadOnly(true)`

If another dependency still pulls in `net.sf.ucanaccess:ucanaccess`, exclude it there. Both artifacts contain the same classes, and whichever comes first on the classpath wins:

```xml
<exclusions>
  <exclusion>
    <groupId>net.sf.ucanaccess</groupId>
    <artifactId>ucanaccess</artifactId>
  </exclusion>
</exclusions>
```

You get current Jackcess/HSQLDB versions (with their CVE fixes), tested Java 11/17/21 support on Linux and Windows, and active maintenance, with the same JDBC driver class and connection URL you already use.

<p style="height: 20px;">&nbsp;</p>

## <picture><source media="(prefers-color-scheme: dark)" srcset=".github/icons/rocket-dark.svg"><img src=".github/icons/rocket.svg" height="20" alt=""></picture> Quick Start

Connecting to your database is as simple as:

```java
import java.sql.Connection;
import java.sql.DriverManager;

String url = "jdbc:ucanaccess://C:/path/to/your/database.accdb";
try (Connection conn = DriverManager.getConnection(url)) {
    // your code here
}
```

<p style="height: 20px;">&nbsp;</p>

## <picture><source media="(prefers-color-scheme: dark)" srcset=".github/icons/terminal-2-dark.svg"><img src=".github/icons/terminal-2.svg" height="20" alt=""></picture> Console

<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/demo/console-demo-dark.svg">
    <img src=".github/demo/console-demo.svg" width="846" alt="Animated UCanAccess console session: listing tables, running Access SQL and exporting CSV">
  </picture>
</div>

UCanAccess comes with a small interactive SQL console. It is the quickest way to look into an Access database
without writing any code. Download the
[uber jar](https://repo1.maven.org/maven2/io/github/spannm/ucanaccess/5.5.0/ucanaccess-5.5.0-uber.jar), which
contains all dependencies, and pass it the database file:

```shell
java -jar ucanaccess-5.5.0-uber.jar /path/to/your/database.accdb
```

Enter SQL statements at the `UCanAccess>` prompt and end each one with a semicolon. Results are printed as a table,
`quit` leaves the console. A statement given after the file name is executed once, without an interactive session:

```shell
java -jar ucanaccess-5.5.0-uber.jar /path/to/your/database.accdb "SELECT * FROM Customers"
```

The `tables` command lists the tables and queries of the database. The `export` command writes the last result or
a whole table to a CSV file, e.g. `export -t Customers customers.csv;`.
See [JDBC client tools](https://spannm.github.io/ucanaccess/30-jdbc-client-tools.html) for all options.

<p style="height: 20px;">&nbsp;</p>

## <picture><source media="(prefers-color-scheme: dark)" srcset=".github/icons/link-dark.svg"><img src=".github/icons/link.svg" height="20" alt=""></picture> Linked Tables & Untrusted Databases

If the `.accdb`/`.mdb` file you open contains linked tables, UCanAccess automatically opens the linked database files
so those tables can be read. Local linked paths are resolved as before, but a linked table pointing to a
**network/UNC path** (e.g. `\\server\share\linked.accdb`) is rejected by default with an `AccessDeniedException`:
such a path is taken verbatim from the database file, so a database from an untrusted source could otherwise make
your JVM reach out to an arbitrary host as soon as the linked table is touched.

If you trust the linked network paths in a given database, opt back in explicitly via the `allowRemoteLinks`
connection property:

```java
String url = "jdbc:ucanaccess://C:/path/to/your/database.accdb;allowRemoteLinks=true";
```

<p style="height: 20px;">&nbsp;</p>

## <picture><source media="(prefers-color-scheme: dark)" srcset=".github/icons/home-dark.svg"><img src=".github/icons/home.svg" height="20" alt=""></picture> Why a New Home?

The original project (developed by Marco Amadei and Gord Thompson) was the gold standard for Access connectivity but went quiet in 2020, leaving `net.sf.ucanaccess:ucanaccess` unmaintained at version 5.0.1.
As a long-time contributor and Java enthusiast, I decided to give UCanAccess a **new home**.

My goal is to keep this essential tool alive, maintain a **high test coverage** (JUnit 5), and ensure it meets modern **Clean Code** and **SOLID** standards. If you maintain a project that still depends on `net.sf.ucanaccess`, see [Migrating from `net.sf.ucanaccess`](#--migrating-from-netsfucanaccess) above - a PR bumping the dependency is very welcome.

<p style="height: 20px;">&nbsp;</p>

## <picture><source media="(prefers-color-scheme: dark)" srcset=".github/icons/git-pull-request-dark.svg"><img src=".github/icons/git-pull-request.svg" height="20" alt=""></picture> Contributions welcome!

Got a bug to fix or a feature to add?

1. Check out the [Issues](https://github.com/spannm/ucanaccess/issues)
2. [Fork](https://github.com/spannm/ucanaccess/fork) the Repo
3. Submit a [Pull Request](https://github.com/spannm/ucanaccess/pulls)

*Note: Please ensure your code follows the project's quality standards (Checkstyle, PMD are enforced in the build)*.

### <picture><source media="(prefers-color-scheme: dark)" srcset=".github/icons/scale-dark.svg"><img src=".github/icons/scale.svg" height="20" alt=""></picture> License

UCanAccess is licensed under the **Apache License, Version 2.0**.

<p style="height: 40px;">&nbsp;</p>

<div align="center">
<table style="border-collapse: collapse;">
  <tr>
    <td align="center" style="padding: 40px; border: 2px solid #3a82c2;">
      <picture><img src=".github/icons/star.svg" height="20" alt=""></picture> <picture><img src=".github/icons/star.svg" height="28" alt=""></picture> <picture><img src=".github/icons/star.svg" height="20" alt=""></picture><br><br>
      <strong>Enjoying UCanAccess? Please <a href="https://github.com/spannm/ucanaccess">leave a star</a> to support the project!</strong><br>
      <small>Your stars help to keep the bridge between Java and Access alive and visible.</small>
    </td>
  </tr>
</table>
</div>
