# Building the database image

Stellio provides a default Docker image for its database, [`stellio/stellio-timescale-postgis`](https://hub.docker.com/r/stellio/stellio-timescale-postgis),
bundling PostgreSQL with the TimescaleDB and PostGIS extensions. It is the image used in the `docker-compose-dependencies.yml`
file of the repository.

If you need another combination of versions (for instance to stay on an older PostgreSQL major version that is still
supported), you can build your own image with the procedure described below.

## Image tags

The tags of the image follow the `<PostgreSQL major version>-<TimescaleDB version>-<PostGIS version>` pattern.
For instance, `18-2.31.0-3.7` contains PostgreSQL 18, TimescaleDB 2.31.0 and PostGIS 3.7.

## Building the image

The image is based on the [kartoza/docker-postgis](https://github.com/kartoza/docker-postgis) project, which provides
PostgreSQL and PostGIS, and can optionally add TimescaleDB.

Start by cloning the project:

```shell
git clone https://github.com/kartoza/docker-postgis.git
cd docker-postgis
```

The image is built for both `linux/amd64` and `linux/arm64` platforms. If needed, create a multi-platform builder first:

```shell
docker buildx create --use --platform=linux/arm64,linux/amd64 --name multi-platform-builder

# check it is correctly created
docker buildx inspect --bootstrap
```

Then build the image, adapting the PostgreSQL, TimescaleDB and PostGIS versions, as well as the tag, to your needs:

```shell
docker buildx build \
    --build-arg POSTGRES_MAJOR_VERSION=18 \
    --build-arg TIMESCALE_VERSION=2-2.31.0 \
    --build-arg POSTGIS_MINOR_RELEASE=7 \
    --build-arg BUILD_TIMESCALE=true \
    --build-arg GENERATE_ALL_LOCALE= \
    --build-arg LANGS="en_US.UTF-8" \
    --platform=linux/amd64,linux/arm64 \
    --target postgis-prod \
    --progress=plain \
    --tag my-registry/stellio-timescale-postgis:18-2.31.0-3.7 \
    --output type=image,push=true .
```

The versions are selected with the following build arguments:

- `POSTGRES_MAJOR_VERSION`: the PostgreSQL major version (e.g. `18`)
- `TIMESCALE_VERSION`: the TimescaleDB version, prefixed with its major version (e.g. `2-2.31.0` for TimescaleDB 2.31.0)
- `POSTGIS_MINOR_RELEASE`: the minor version of PostGIS 3 (e.g. `7` for PostGIS 3.7)

Once a container is started from the image, you can check the installed versions of the extensions with:

```shell
docker exec -it stellio-postgres psql --host=localhost -d stellio_search -U stellio -W -X -c "\dx"
```

Once the image is built and pushed, update the `image:` line of the `postgres` service in your Docker Compose
configuration to use it.

Before using a custom image in production, check that the PostgreSQL, TimescaleDB and PostGIS versions are supported
by the Stellio version you are running, and test it on a copy of your data.
