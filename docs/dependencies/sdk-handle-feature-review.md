> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# SDK sealed-handle feature delta — internal Linux candidate

LF-DX003 uses the existing private Unix stream to transfer one sealed SDK file
descriptor with SCM_RIGHTS. `rustix` 1.1.5's safe `sendmsg`, `SendAncillaryBuffer`
and borrowed-descriptor APIs require its `net` feature. The addition enables
`linux-raw-sys` 0.12.1 features `if_ether`, `net`, `netlink` and `xdp` through the
locked crate's feature graph. No dependency version/package/archive/build script,
license selection or Cargo.lock byte changed; no acquisition was performed.

The installed safe API was inspected in
`rustix-1.1.5/src/net/send_recv/msg.rs`: bounded aligned `MaybeUninit` ancillary
storage, a single borrowed descriptor and one marker byte are supplied to the
existing stream; `NOSIGNAL` prevents process termination on a closed peer.
The caller retains the file and its existing deadline/backpressure policy.
New product Rust contains no `unsafe`. The inherited whole-source lexical
unsafe inventory already includes these source files; it is not proof of
reachability or absence of bugs. The wider enabled network API is inventoried;
the new application code performs no internet connection or listener operation.

Sealed anonymous files use existing reviewed `fs` APIs: CLOEXEC/ALLOW_SEALING,
write exact container, add SEAL/WRITE/SHRINK/GROW, read seals back, independently
rehash all sealed bytes and reset offset. Python receives CLOEXEC descriptors,
checks regular type/size/seals and digest, reads bounded bytes using the same
handle, then closes every received descriptor before code loading. Missing
Python constant names are an observed prepared-build property; the explicit
Linux UAPI values F_ADD_SEALS=1033, F_GET_SEALS=1034 and mask 0x0f were checked
against `/usr/include/linux/fcntl.h:38–49` and
`/usr/include/asm-generic/fcntl.h:191`, then exercised against Rust-created
seals and real unsealed/incorrect/extra handles. No portable support follows.

The old frontend-product inventory correctly refuses FEATURES_CHANGED for the
two packages and remains untouched. The successor
`qualification/candidates/sdk-bundle/workspace-inventory-v1.json` preserves all
earlier source/license/advisory observations and their timestamps, binding only
the exact inspected additions above. Its rebind does not renew advisory, legal,
distribution, platform or release clearance. Existing LF-T010 receipts/readers
retain the old inventory scope. This is a self-review of the input, not independent release review; the
new transfer/loader boundary also requires independent critical review and
gated-worker integration before LF-DX003 can close.
