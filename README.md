# QTV implemented in golang

## Features

* All features from original QTV, except for RSS and admin HTTP page
* Demo upload via HTTP interface
* Better code base, should be easier for others to contribute and support
* Build-in HTTP server from golang (faster, support HTTPS and HTTP/2, easier to extend)
* IPv6 support, configurable
* Logging support JSON format or pretty colored format for console, configurable

## Compiling
Recent version of golang tools required, so for average user
using docker is probably the simplest way.

HINT: by default `make` without parameters will execute
two targets: *update* and *build*, so average user will compile with recent golang packages,
but it somewhat slow if you execute make command frequently,
if you want to do it faster execute `make build`, you still need to execute `make update` at least once after you get source code.

### Compiling a Linux binary

#### Using docker (recommended, unless you have recent golang in system)
```
docker pull golang
docker run --rm -v "$PWD":/qtv -w /qtv golang:latest make
```

#### Using go from the system
```
make
```

### Compiling a Windows binary

#### Using docker
```
docker pull golang
docker run --rm -v "$PWD":/qtv -w /qtv -e GOOS=windows golang:latest make
```

## Configuring
Configuration explained in [qtv.cfg](resources/qtv.cfg), that file executed by default.

### Reverse QTV over a Unix socket

QTV can receive reverse streams from ezQuake servers on the same POSIX host
through one Unix socket. QTV reads the socket path and shared key from
`qtv.cfg` at startup.

```cfg
qtv_reverse_unix_socket "/var/run/qtv/reverse.sock"
qtv_reverse_secret "<64 hexadecimal digits>"
listen_address ":28000"
address "proxy.example.net:28000"
```

Create the socket directory before starting QTV. It must belong to the account
running QTV, with group and other write permissions disabled. Mode `0700`
works when the game servers run as the same user. With separate accounts,
grant those servers permission to traverse the directory and connect to the
socket. Keep the directory and its `.lock` file in place while QTV is running.

Load each ezQuake server's private `reverse.cfg` with `+exec reverse.cfg`.
Use the same socket path and shared key for all servers.

```cfg
qtv_reverse_address "unix:/var/run/qtv/reverse.sock"
qtv_reverse_secret "<64 hexadecimal digits>"
```

Spectators still connect to QTV over TCP. `listen_address` configures the TCP
listener, and `address` gives the public `host:port` advertised to spectators.

## Command line
Everything is configured with config file [qtv.cfg](resources/qtv.cfg).
There is no useful command line switches.

Unlike traditional quake engines if you wish to pass commands
from command line to be executed by QTV then you have to use it as is:
```
./qtv exec example.cfg
```
If you need to pass multiple commands then you have to use semicolon (you have to escape it from the shell):
```
./qtv exec example1.cfg ";" exec example2.cfg
```
