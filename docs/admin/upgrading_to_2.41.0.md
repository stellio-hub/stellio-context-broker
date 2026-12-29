# Upgrading to 2.41.0

This note describes the necessary steps to upgrade to Stellio 2.41.0

## Upgrade of TimescaleDB

This release upgrades the Docker image of the `postgres` service: from `stellio/stellio-timescale-postgis:18-2.31.0-3.7` to
  [`stellio/stellio-timescale-postgis:18-2.32.3-3.7`](https://hub.docker.com/repository/docker/stellio/stellio-timescale-postgis/tags/18-2.32.3-3.7/sha256:085ba783ab33558655b0408c34a3e545bcc38ca13b10cfaa5dabcba0c706e35d)

The upgrade is done in a single restart of the platform.

Remember to do a backup of the databases before starting the upgrade!

### 1 - Update the image

If you use the `docker-compose-dependencies.yml` file provided by Stellio, it is already up-to-date. Otherwise, edit
the `image:` line of the `postgres` service:

```diff
-    image: stellio/stellio-timescale-postgis:18-2.31.0-3.7
+    image: stellio/stellio-timescale-postgis:18-2.32.3-3.7
```

### 2 - Restart the platform

```shell
docker compose pull
docker compose up -d && docker compose logs -f --tail=100
```

### 3 - Update the TimescaleDB extension

```shell
docker exec -it stellio-postgres psql --host=localhost -d stellio_search -U stellio -W -X -c "ALTER EXTENSION timescaledb UPDATE;"
docker exec -it stellio-postgres psql --host=localhost -d stellio_subscription -U stellio -W -X -c "ALTER EXTENSION timescaledb UPDATE;"
```

More details on the TimescaleDB upgrade procedure are available in the
[Timescale documentation](https://www.tigerdata.com/docs/deploy/self-hosted/upgrades/upgrade-docker#upgrade-timescaledb-within-docker).
