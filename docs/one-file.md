# Your App as One File

> [!NOTE]
> This is experimental. The way the file works can still change between versions.

`oxide build` puts your app, PHP, OxidePHP and the libraries they need into one file. Copy it to a Linux server and run it. The server needs no PHP, no Docker and no packages.

## Build the File

Install the Composer packages and build your assets first. Then run this in the folder of your app:

```bash
docker run --rm --user "$(id -u):$(id -g)" -v "$PWD":/src -w /src \
  --entrypoint oxide ghcr.io/goncalosoaresdev/oxidephp:php8.4 build -o shop
```

With rootless Docker, leave out `--user`.

The file gets the PHP version, extensions and settings of the image. If your app needs more extensions, build the file in an image that has them:

```dockerfile
FROM ghcr.io/goncalosoaresdev/oxidephp:php8.4 AS build
USER root
RUN install-oxide-extensions pdo_pgsql gd
COPY . /src
RUN oxide build /src -o /shop

FROM scratch
COPY --from=build /shop /shop
```

```bash
docker build --output . .    # writes the file "shop" to this folder
```

| Option | Description |
| --- | --- |
| `-o`, `--output <file>` | Name of the file. Default: the name of the app folder |
| `-e`, `--env <NAME=value>` | Default for an environment variable, such as `OXIDE_WORKERS=4`. Repeat it for more. A variable that is set on the server wins |
| `--fast` | Quicker build, bigger file |

To make the file smaller, run `composer install --no-dev` before the build.

**These stay out of the file:** `.env` files, `auth.json`, `storage/`, SQLite databases, the cached config, `.git` and `node_modules`. The cached config contains the values of your `.env`.

Everybody who has the file can read your code and the values of `--env`, so never use `--env` for passwords.

## Run It

Put the file in a folder of its own, with your `.env`:

```bash
./shop                              # starts the server on port 8080
./shop --listen 127.0.0.1:3000      # with any option of OxidePHP
./shop artisan migrate --force      # any artisan command
./shop artisan queue:work
./shop php -v                       # the PHP inside the file
```

All `OXIDE_*` [environment variables](configuration.md) work too. For the async worker, set `OXIDE_SCRIPT=laravel-async-worker.php`, on the server or with `--env` when you build.

The folder then contains:

| Name | Contents |
| --- | --- |
| `shop` | Your app |
| `.env` | Your settings. Variables from the environment work as well |
| `storage/` | Everything that Laravel keeps: uploads, logs, sessions. The default SQLite database is `storage/database.sqlite`. **Back this up** |
| `.oxide/` | The unpacked file. You can delete it while the app is stopped |

The first start unpacks the file, so it takes longer than the next ones. To keep all this in another folder than the one with the file, set `OXIDE_HOME`.

It does not matter where you start it from, so a cron job only needs the full path: `* * * * * /srv/shop/shop artisan schedule:run`. Commands run in the unpacked app folder, so give them full paths to your own files too.

## Update

Replace the file and restart. A running server keeps using the old version until you stop it, and the next update removes versions that nothing uses.

To go back, put the old file in place again. That does not undo database migrations.

## Use It in a Container

The file also runs in an empty image. Unpack it when you build the image, so that containers start faster:

```dockerfile
FROM scratch
WORKDIR /srv
COPY shop /srv/shop
RUN ["/srv/shop", "artisan", "--version"]
CMD ["/srv/shop"]
```

## Plain PHP

Apps without Laravel work too. The file starts `worker.php` from the app folder, or the script that you name with `--env OXIDE_SCRIPT=src/server.php`. There is no `.env` or `storage/` link in this case. In `worker.php`, `dirname(__DIR__, 3)` is the folder that the file is in, where you can keep data.

## Limits

- The file runs on Linux with the CPU type it was built on: `x86_64` or `arm64`.
- Files that your app writes outside of `storage/`, for example to `public/uploads`, belong to one version and are gone after an update.
- The user who runs it must be able to write to the folder of the file, or to `OXIDE_HOME`, and the disk must allow programs to run (no `noexec`).
- `imagick` does not work yet. `gd` does.
- Other extensions work if they only need shared libraries. Test those that load their own files from system folders.
