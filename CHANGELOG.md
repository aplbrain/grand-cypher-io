# Changelog

## 0.2.0

- Support Python 3.11 through 3.13.
- Replace Poetry with uv and standard PEP 621 package metadata.
- Preserve parallel relationships with `MultiGraph` and `MultiDiGraph` export
  support and `MultiDiGraph` imports by default.
- Parse and write quoted, multiline CSV values using Python's CSV module.
- Convert typed OpenCypher properties to Python scalar values on import.
- Store imported node labels as sets of strings.
- Validate required, grouped, duplicate, and malformed columns and row widths.
- Remove unused Dask and NumPy dependencies.
