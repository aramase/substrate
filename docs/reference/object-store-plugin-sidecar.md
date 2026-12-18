---
title: "Object Store Plugin Sidecar"
linkTitle: "Object Store Plugin"
weight: 8
description: >
  What the substrate chart guarantees an object store plugin that replaces the in-tree objectstore-plugin sidecars.
---

# Object Store Plugin Sidecar Contract

Substrate moves snapshots and sandbox assets through two `objectstore-plugin`
sidecars. They serve the
[object store plugin API](../../api/objectstore/v1/objectstore.proto). The
in-tree plugin supports GCS and S3. A provider can ship its own plugin image
and install it with the [substrate chart](../../charts/substrate/README.md)
without changing substrate.

This page lists what the chart keeps stable for such a plugin. Everything
else in the two pod specs, and everything about the in-tree plugin, may
change in any release.

## Installing a provider plugin

Set these chart values:

- `objectStorePlugin.image`: your image. Pin it by digest.
- `objectStorePlugin.control.args` and `objectStorePlugin.node.args`: your
  plugin's arguments. Each list replaces all of the in-tree plugin's
  arguments for that sidecar.
- `objectStorePlugin.control.startupProbe` and
  `objectStorePlugin.node.startupProbe`. The in-tree probe runs the in-tree
  binary's `healthcheck` subcommand, which your image need not have.
  Kubernetes starts atelet and ate-api-server only once the sidecar's probe
  passes, so make it pass once the plugin serves on its socket.
- `objectStorePlugin.extraEnv`, `objectStorePlugin.extraVolumes` and
  `objectStorePlugin.extraVolumeMounts`: settings and credentials your plugin
  reads. Both sidecars get the same ones.
- `ateApi.snapshotLocation`: a URI your plugin serves.
- `sandboxConfigs.microvm.assetBucket`, for the `microvm` sandbox class. See
  [microVM assets](#microvm-assets).

With `objectStorePlugin.control.args` set, the chart does not require
`objectStorePlugin.transferServiceAccount`. The control sidecar still gets
`ATE_API_SNAPSHOT_TRANSFER_SERVICE_ACCOUNT`, which is empty unless you set it.

[`values-object-store-plugin-example.yaml`](../../charts/substrate/values-object-store-plugin-example.yaml)
installs the [Azure Blob plugin](https://github.com/agent-substrate-plugins/objectstore-azure-blob).
The chart's unit tests render it.

## Sidecars

| Workload | Socket | Services | Caller |
| :--- | :--- | :--- | :--- |
| DaemonSet `atelet` | `/run/objectstore-plugin/node.sock` | `NodeProvider`, `AssetProvider` | atelet |
| Deployment `ate-api-server` | `/run/objectstore-plugin/control.sock` | `ControlProvider` | ate-api-server |

- Each sidecar is the init container named `objectstore-plugin`, with
  `restartPolicy: Always`. It outlives the main container, so transfers in
  flight while the main container drains can finish.
- The plugin serves gRPC on the socket in the `objectstore-plugin` volume,
  which both containers mount at `/run/objectstore-plugin`. The proto
  comments define each RPC and the codes it returns.
- Local paths in `NodeProvider` and `AssetProvider` requests are under
  `/var/lib/ate`. The node sidecar mounts it from the host with
  `HostToContainer` propagation, and runs as root with every capability
  dropped.
- The node sidecar mounts an `emptyDir` at
  `/var/lib/objectstore-plugin/asset-staging`, outside `/var/lib/ate`, for
  asset downloads in progress.

## Certificates

The sidecars mount these projected volumes:

| Sidecar | Volume | Path | Files |
| :--- | :--- | :--- | :--- |
| node | `servicedns-ca` | `/run/servicedns.podcert.ate.dev` | `trust-bundle.pem` |
| control | `servicedns` | `/run/servicedns.podcert.ate.dev` | `credential-bundle.pem`, `trust-bundle.pem` |
| control | `podidentity` | `/run/podidentity.podcert.ate.dev` | `credential-bundle.pem`, `trust-bundle.pem` |

- `trust-bundle.pem` under `/run/servicedns.podcert.ate.dev` holds the CAs of
  the `servicedns.podcert.ate.dev/identity` signer. It verifies the
  certificates ate-api-server and ate-idp-server serve.
- The `servicedns` credential bundle is the ate-api-server pod's serving
  certificate for its `api` Service.
- The `podidentity` credential bundle is the ate-api-server pod's identity.
  With it the control sidecar can call ate-api-server at `127.0.0.1:443`,
  with the `api` Service's DNS name as the server name. It holds the
  `api_server_sidecar` role, which may only get actors.
- atelet accepts the same identity. Its `Atelet` gRPC service admits only the
  caller named by `--herder-allowed-spiffe-id`, the ate-api-server identity.
  So the control sidecar can also call `Atelet` on every node, to run,
  checkpoint, restore and terminate actors. Run only images you trust in the
  control sidecar.

## Exchange port

The control sidecar may serve TCP port 8445, named `exchange`. The `api`
Service forwards its `exchange` port 8445 to it, and the `ate-api-server`
NetworkPolicy admits that port only from atelet pods. Node sidecars reach
it on port 8445 of the `api` Service's DNS name. Serve TLS with the
`servicedns` credential bundle, and verify it on the node with the
`servicedns-ca` trust bundle.

The protocol on the port is the plugin's own. The in-tree plugin runs its
credential exchange there, and that protocol is private. A plugin that
serves no exchange can leave the port unused.

## Actor JWTs

Each `NodeProvider` request carries the actor's JWT, with the audience
`objectstore-plugin.ate.dev`, for plugins that authorize storage per actor.
[Actor JWTs](../guides/actor-jwts.md) describes the token and how to verify
it.

- The control sidecar gets the issuer ate-api-server mints with in
  `ATE_API_ACTOR_JWT_ISSUER`. The node sidecar gets no issuer setting, so pass
  it in `objectStorePlugin.node.args` or `objectStorePlugin.extraEnv`.
- The default issuer, the `idp` Service, serves a certificate the
  `servicedns` trust bundle verifies. Both sidecars mount it. See
  [Reaching the issuer](../guides/actor-jwts.md#reaching-the-issuer).

## microVM assets

`ate-setup` uploads the `microvm` sandbox class's guest assets only to GCS
and S3. For a location your plugin serves, upload them yourself and set
`sandboxConfigs.microvm.assetBucket` to it, as
`<scheme>://<bucket>[/<prefix>]`.

The `microvm` SandboxConfig fetches each asset from
`<assetBucket>/microvm-assets/<arch>/<sha256>` through the node plugin, so:

1. Get `cloud-hypervisor`, `virtiofsd`, `vmlinux` and `rootfs.img` for each
   node architecture (`amd64`, `arm64`).
   [Running the microVM runtime locally](../dev/microvm-local.md) says where
   they come from. A `gcs` or `s3` install with `ate-setup` assembles them
   into `bin/microvm-assets/<arch>/` of the checkout.
2. Check each file's SHA-256 against its entry in
   [`sandboxconfig-microvm.yaml.tmpl`](../../manifests/ate-install/sandboxconfig-microvm.yaml.tmpl).
   The template names `vmlinux` `kata-kernel` and `rootfs.img` `kata-image`.
3. Upload each file to `<assetBucket>/microvm-assets/<arch>/<sha256>`.

The location must not overlap a snapshot location, because the plugin must
refuse to serve snapshots as assets. Your node plugin must serve the
location's scheme through `AssetProvider`.

## Not part of the contract

These may change in any release. Render your values against each release.

- The in-tree plugin's subcommands, flags and environment.
- Other containers, volumes, resources and settings of the two pods.
- The in-tree credential exchange protocol, and the Go packages under
  `internal/`.
