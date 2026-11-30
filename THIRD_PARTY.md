# Third party sources

Query Budget links to Apache DataFusion 56.0.0 via crates.io. The [Apache Software Foundation release tag](https://github.com/apache/datafusion/releases/tag/56.0.0) resolves to commit `7e7ae72a820e2bf87da1205b96639fba334ed2f7`. The GitHub tag API reported the tag signature verified.

The tagged [Apache DataFusion license](https://github.com/apache/datafusion/blob/56.0.0/LICENSE.txt) and [Apache DataFusion notice](https://github.com/apache/datafusion/blob/56.0.0/NOTICE.txt) are preserved in [third_party/apache-datafusion](third_party/apache-datafusion). The local budget, fixture and demo use DataFusion's public APIs. Cargo resolves the engine and other dependencies from [Cargo.lock](Cargo.lock).
