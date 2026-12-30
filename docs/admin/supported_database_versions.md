# Supported database versions

Stellio relies on PostgreSQL, with the TimescaleDB and PostGIS extensions. This page describes which versions of these
components are supported by each Stellio release, and the policy followed to decide when they evolve.

## Support policy

- **PostgreSQL**: Stellio supports the PostgreSQL major versions that are both
  [maintained by the PostgreSQL community](https://www.postgresql.org/support/versioning/) and supported by the
  TimescaleDB and PostGIS versions shipped in the default database image. A new PostgreSQL major version is first
  introduced as *recommended*, while the previous ones remain supported. Dropping a PostgreSQL major version is driven
  by its end of support (by the PostgreSQL community, TimescaleDB or PostGIS), and is announced in the release notes at
  least six months in advance.
- **TimescaleDB and PostGIS**: their new versions are integrated regularly in the default database image, as they
  bring performance improvements and security fixes. Upgrading them is done in place (with
  `ALTER EXTENSION ... UPDATE`) and is recommended as part of a regular maintenance, but the minimum supported versions
  are only raised when Stellio actually needs a newer version.
- **Default database image**: the [`stellio/stellio-timescale-postgis`](https://hub.docker.com/r/stellio/stellio-timescale-postgis)
  image used in the `docker-compose-dependencies.yml` file contains the recommended versions. To use another
  supported combination of versions, you can [build your own image](building_the_database_image.md).
- **Tests**: the test suite of Stellio is run against the default database image and against the oldest supported
  combination of versions.

Releases that require a manual action on the database are identified in the release notes and come with a dedicated
upgrade guide (see [General notes](upgrading_general_notes.md)).

## Versions per Stellio release

| Stellio     | Default image   | Supported PostgreSQL | Minimum TimescaleDB | Minimum PostGIS |
|-------------|-----------------|----------------------|---------------------|-----------------|
| 2.41.x      | `18-2.32.3-3.7` | 16 (1), 17, 18       | 2.26.4              | 3.6             |
| 2.39.x      | `18-2.31.0-3.7` | 16 (1), 17, 18       | 2.26.4              | 3.6             |
| 2.38.x      | `18-2.29.2-3.6` | 16, 17, 18           | 2.26.4              | 3.6             |
| 2.37.x      | `18-2.29.2-3.6` | 16, 17, 18           | 2.26.4              | 3.6             |

(1) With PostgreSQL 16, Stellio 2.39.0 and 2.39.1 require the [transaction timeout](misc_configuration_tips.md#configure-the-transaction-timeout)
to be disabled (`APPLICATION_TRANSACTION_TIMEOUT=0s`), as it relies on a PostgreSQL 17 feature. Later releases
automatically disable it when running with PostgreSQL 16.

Releases before 2.37.0 were only tested with the versions of their default image, as defined in the
`docker-compose-dependencies.yml` file of the release.

PostgreSQL 19 is not supported yet. It will be added once it is supported by TimescaleDB.

## Available images

The following images are published for the PostgreSQL versions supported by the latest release:

| PostgreSQL | Image           | TimescaleDB | PostGIS | Note                       |
|------------|-----------------|-------------|---------|----------------------------|
| 18         | `18-2.32.3-3.7` | 2.32.3      | 3.7     | Default image since 2.41.0 |
| 18         | `18-2.31.0-3.7` | 2.31.0      | 3.7     | Default image since 2.39.0 |
| 16         | `16-2.31.0-3.7` | 2.31.0      | 3.7     |                            |

No image is published for PostgreSQL 17, you can [build one](building_the_database_image.md) if needed.
