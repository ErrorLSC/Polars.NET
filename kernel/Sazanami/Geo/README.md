# Kaminari.Sazanami.Geo

Geometries as the file formats hold them: ISO well-known binary (WKB) values, their types and bounding boxes (planar
for GEOMETRY, spherical for GEOGRAPHY), the GeoArrow `geoarrow.wkb` extension and its CRS metadata, and the `Wkb`
member type of typed rows. Look here before reading WKB, computing a bounding box or writing GeoArrow metadata of your
own.

## Which one to use

| You need | Use |
|---|---|
| A geometry as a member of a typed row (read without copying, or kept) | `Wkb` (`Bytes`, `Type`, `Bounds`, `Copy`) |
| A `Wkb` member written as a GEOMETRY or GEOGRAPHY column, with its CRS (and edges) | `[Geometry(crs)]` / `[Geography(crs) { Edges = ... }]` |
| A geometry type: its kind and Z / M dimensions, as an ISO code or WKT name | `WkbType` (`Code`, `TryFromCode`, `ToString`), `WkbShape` |
| A bounding box (X may wrap around the antimeridian), and whether two boxes meet | `GeoBox` (`WrapsX`, `Intersects`) |
| The box of one geometry | `WkbBounds.Box` |
| The bounds and types of a column of geometries (Parquet's geospatial statistics) | `WkbBounds.Of` → `GeoBoundsBuilder` |
| Bounds accumulated geometry by geometry, merged across builders | `GeoBoundsBuilder` (`Add(wkb)`, `Add(in other)`, `Box`, `Types`) |
| Bounds of GEOGRAPHY values with spherical edges | `GeographyBoundsBuilder` (`Add`, `Box`, `Types`) |
| The `geoarrow.wkb` extension: its name, metadata keys, metadata written and parsed | `GeoArrowWkb` (`ExtensionName`, `NameKey`, `MetadataKey`, `Metadata`, `Parse`) |
| A CRS as GeoArrow metadata carries it, and as Parquet writes it | `GeoCrs` (`Crs84`, the `crs_type` constants), `GeoArrowWkb.FromParquet` |

## Well-known binary

* **ISO WKB only**: type codes are the kind plus 1000 for Z, 2000 for M, 3000 for both (the codes Parquet's
  `geospatial_types` and GeoParquet list). `WkbType.TryFromCode` takes kinds 1–17.
* **Every count and length is checked** against the bytes there are; collections nested deeper than a fixed limit are
  refused. A value that is not one well-formed geometry throws `InvalidDataException` (`WkbBounds.Of` names its row).
* **Curved geometries** (circular strings, curve polygons) are refused by the bounds builders: their bounds are not
  their vertices'.

## Wkb

* Rows read with a typed reader's `ReadRows` point into their batch: nothing is copied or allocated per row, and a
  value is readable until the reader moves past that batch (then reading throws `ObjectDisposedException`). `Copy()`
  keeps a value; rows read with `ReadList` stay readable.
* `new Wkb(bytes)` copies and checks the bytes whole. `default` holds no geometry (`HasValue` false).
* Two values are equal when their bytes are.
* The CRS and edges belong to the column, not to the value: they are given by `[Geometry]` / `[Geography]` on the
  member. Without a CRS a column is OGC:CRS84 (longitude and latitude on WGS 84); a geography's edges default to
  `spherical` (also `vincenty`, `thomas`, `andoyer`, `karney`).

## Bounds

* **`GeoBoundsBuilder`** follows Parquet's geospatial statistics: per dimension the least and greatest value, NaN
  skipped (an empty point is all NaN); a dimension without a value is left out, and without X or Y there is no box
  (`Box` is null). `Types` lists the kinds of the geometries added (not of their parts), each once.
* **`GeographyBoundsBuilder`** bounds longitude and latitude in degrees as S2 does: edges are great-circle arcs
  (latitude bulging toward a pole, longitudes the shorter way round), a ring's interior is the smaller of its sides,
  and the box may wrap around the antimeridian (`XMin > XMax`). Z and M are bounded as values.
* **`GeoBox.Intersects`** treats a NaN bound as overlapping everything, and compares Z and M only where both boxes have
  them.

## GeoArrow and CRS

* **`GeoArrowWkb.Metadata(crs, edges)`** writes the extension metadata as compact JSON (null CRS: not known; null
  edges: planar); **`Parse`** reads it back (`FormatException` when it is not a JSON object of those members).
* **`GeoCrs`** holds a CRS as a string (an authority code, an SRID, WKT2) or a PROJJSON object (`IsJson`), with an
  optional `crs_type` (`ProjJsonType`, `AuthorityCodeType`, `SridType`, `Wkt2Type`).
* **`GeoArrowWkb.FromParquet`** maps a Parquet GEOMETRY / GEOGRAPHY `crs` as Arrow C++ does: none is OGC:CRS84,
  `srid:N` an SRID (any case), inline JSON a PROJJSON object, other text a string.
