const std = @import("std");

/// The libcrypto family `baskingspot/tls` builds against. The names are tls's
/// and http's own `-Dcrypto` values: `auto` follows the libcrypto headers the
/// build can see, `native` is pure Zig with no libcrypto.
const CryptoBackend = enum { auto, native, openssl, @"aws-lc", boringssl };

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const expose_tls = b.option(bool, "tls", "Enable grpc_tls and its TLS dependencies") orelse
        (b.pkg_hash.len == 0);
    // tls v0.5 changed its default backend from `auto` to `native`, and native
    // signs neither RSA nor encrypted PEM. A TLS build keeps the backend it had
    // before that bump, so credentials the conformance runner supplies load as
    // they always did. `-Dcrypto=native` opts out of libcrypto entirely.
    const crypto_backend = b.option(
        CryptoBackend,
        "crypto",
        "TLS crypto backend: auto (default) follows the libcrypto headers; " ++
            "native needs no libcrypto but cannot sign RSA",
    ) orelse .auto;

    // The same backend reaches http and grpc's own tls import, so the graph
    // holds one tls package and `http.tls` and `grpc_tls` share its types. The
    // core build passes neither: a consumer that does not opt into TLS gets
    // http's default, with no libcrypto in its configure path.
    const http_dep = if (expose_tls)
        b.dependency("http", .{
            .target = target,
            .optimize = optimize,
            .crypto = crypto_backend,
        })
    else
        b.dependency("http", .{ .target = target, .optimize = optimize });
    const stdx_dep = b.dependency("stdx", .{ .target = target, .optimize = optimize });
    const tls_dep = if (expose_tls) (b.dependencyLazy("tls", .{
        .target = target,
        .optimize = optimize,
        .crypto = crypto_backend,
    }) catch null) else null;

    // Core consumers configure HTTP and compress. http's fold carries tls in
    // its graph, but that package's default links no crypto, so the core
    // module still does not. `grpc_tls` is a separate opt-in; compress is
    // required: the gRPC compression registry is wire format.
    const compress_dep = b.dependency("compress", .{
        .target = target,
        .optimize = optimize,
    });
    const mod = b.addModule("grpc", .{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "http", .module = http_dep.module("http") },
            .{ .name = "stdx", .module = stdx_dep.module("stdx") },
            .{ .name = "compress", .module = compress_dep.module("compress") },
        },
    });

    // The module appears once the tls package is fetched: the first configure
    // pass returns null and the build runner fetches it. `http.tls` already
    // carries the same package for every consumer of this module.
    const tls_mod: ?*std.Build.Module = if (expose_tls) tls: {
        const dep = tls_dep orelse break :tls null;
        const module = b.addModule("grpc_tls", .{
            .root_source_file = b.path("src/tls.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "grpc", .module = mod },
                .{ .name = "http", .module = http_dep.module("http") },
                .{ .name = "tls", .module = dep.module("tls") },
                .{ .name = "tls_std", .module = dep.module("tls_std") },
                .{ .name = "stdx", .module = stdx_dep.module("stdx") },
            },
        });
        module.link_libc = true;
        break :tls module;
    } else null;

    if (b.pkg_hash.len != 0) return;

    const testingx_dep = (b.dependencyLazy("testingx", .{ .target = target }) catch null);
    const test_runner: ?std.Build.Step.Compile.TestRunner = if (testingx_dep) |dep|
        .{ .path = dep.path("src/runner.zig"), .mode = .simple }
    else
        null;
    const conformance_test_step = b.step(
        "test-conformance",
        "Run the conformance harness unit tests",
    );

    // The README example, compiled on every run so it cannot rot. It is not run:
    // it wants a server that speaks helloworld.Greeter.
    // The examples speak protobuf, so they need the codec. It is lazy: a
    // consumer of grpc never fetches it, and a fresh tree pulls it once.
    const protobuf_dep = (b.dependencyLazy("protobuf", .{
        .target = target,
        .optimize = optimize,
    }) catch null);
    if (protobuf_dep) |pb_dep| {
        const example_step = b.step("example", "Build the examples");

        const unary_example = b.addExecutable(.{
            .name = "unary-example",
            .root_module = b.createModule(.{
                .root_source_file = b.path("examples/unary.zig"),
                .target = target,
                .optimize = optimize,
                .imports = &.{
                    .{ .name = "grpc", .module = mod },
                    .{ .name = "protobuf", .module = pb_dep.module("protobuf") },
                },
            }),
        });
        example_step.dependOn(&unary_example.step);

        const run_unary = b.addRunArtifact(unary_example);
        passthruArgs(b, run_unary);
        b.step("demo-unary", "Call the greeter example").dependOn(&run_unary.step);

        const greeter_example = b.addExecutable(.{
            .name = "greeter-example",
            .root_module = b.createModule(.{
                .root_source_file = b.path("examples/greeter.zig"),
                .target = target,
                .optimize = optimize,
                .imports = &.{
                    .{ .name = "grpc", .module = mod },
                    .{ .name = "protobuf", .module = pb_dep.module("protobuf") },
                },
            }),
        });
        example_step.dependOn(&greeter_example.step);

        // The kitchen-sink pair: the same service served and called two ways.
        // `kitchen-blocking` and `kitchen-readiness` run to completion on
        // loopback, so each is a self-checking demo.
        const kitchens = [_]struct { name: []const u8, path: []const u8, about: []const u8 }{
            .{
                .name = "kitchen-blocking",
                .path = "examples/kitchen_blocking.zig",
                .about = "Run the threaded blocking kitchen-sink demo",
            },
            .{
                .name = "kitchen-readiness",
                .path = "examples/kitchen_readiness.zig",
                .about = "Run the epoll readiness kitchen-sink demo",
            },
        };
        for (kitchens) |entry| {
            const exe = b.addExecutable(.{
                .name = entry.name,
                .root_module = b.createModule(.{
                    .root_source_file = b.path(entry.path),
                    .target = target,
                    .optimize = optimize,
                    .imports = &.{
                        .{ .name = "grpc", .module = mod },
                        .{ .name = "protobuf", .module = pb_dep.module("protobuf") },
                    },
                }),
            });
            example_step.dependOn(&exe.step);
            const run = b.addRunArtifact(exe);
            passthruArgs(b, run);
            b.step(entry.name, entry.about).dependOn(&run.step);
        }

        // The conformance client the connectrpc runner drives over stdin and
        // stdout. Dev-only, like the examples.
        if (tls_mod) |tls_module| {
            const conformance_client = b.addExecutable(.{
                .name = "conformance-client",
                .root_module = b.createModule(.{
                    .root_source_file = b.path("conformance/main.zig"),
                    .target = target,
                    .optimize = optimize,
                    .imports = &.{
                        .{ .name = "grpc", .module = mod },
                        .{ .name = "http", .module = http_dep.module("http") },
                        .{ .name = "grpc_tls", .module = tls_module },
                        .{ .name = "protobuf", .module = pb_dep.module("protobuf") },
                        .{ .name = "stdx", .module = stdx_dep.module("stdx") },
                        .{ .name = "compress", .module = compress_dep.module("compress") },
                    },
                }),
            });
            // The TLS transport brings libcrypto, exactly as the server engine
            // does; the library itself still links no crypto.
            conformance_client.root_module.link_libc = true;
            conformance_client.step.dependOn(b.getInstallStep());
            b.step("conformance-client", "Build the conformance client under test")
                .dependOn(&b.addInstallArtifact(conformance_client, .{}).step);

            if (tls_dep) |crypto_dep| {
                const conformance_server = b.addExecutable(.{
                    .name = "conformance-server",
                    .root_module = b.createModule(.{
                        .root_source_file = b.path("conformance/server_main.zig"),
                        .target = target,
                        .optimize = optimize,
                        .imports = &.{
                            .{ .name = "grpc", .module = mod },
                            .{ .name = "grpc_tls", .module = tls_module },
                            .{ .name = "http", .module = http_dep.module("http") },
                            .{ .name = "tls", .module = crypto_dep.module("tls") },
                            .{ .name = "protobuf", .module = pb_dep.module("protobuf") },
                            .{ .name = "stdx", .module = stdx_dep.module("stdx") },
                            .{ .name = "compress", .module = compress_dep.module("compress") },
                        },
                    }),
                });
                conformance_server.step.dependOn(b.getInstallStep());
                b.step("conformance-server", "Build the conformance server under test")
                    .dependOn(&b.addInstallArtifact(conformance_server, .{}).step);

                const server_tests = b.addTest(.{
                    .root_module = conformance_server.root_module,
                    .test_runner = test_runner,
                });
                const run_server_tests = b.addRunArtifact(server_tests);
                passthruArgs(b, run_server_tests);
                conformance_test_step.dependOn(&run_server_tests.step);
            }
        }

        const run_greeter = b.addRunArtifact(greeter_example);
        passthruArgs(b, run_greeter);
        b.step("serve-greeter", "Serve the greeter example on 127.0.0.1:50051")
            .dependOn(&run_greeter.step);

        const etcd_example = b.addExecutable(.{
            .name = "etcd-example",
            .root_module = b.createModule(.{
                .root_source_file = b.path("examples/etcd.zig"),
                .target = target,
                .optimize = optimize,
                .imports = &.{
                    .{ .name = "grpc", .module = mod },
                    .{ .name = "protobuf", .module = pb_dep.module("protobuf") },
                },
            }),
        });
        const etcd_step = b.step("example-etcd", "Build the etcd example");
        etcd_step.dependOn(&etcd_example.step);

        // Runs an etcd demo against whatever endpoint is passed through. The
        // `demo-etcd` recipe starts a throwaway etcd first.
        const run_etcd = b.addRunArtifact(etcd_example);
        passthruArgs(b, run_etcd);
        b.step("demo-etcd", "Run the etcd example against a running etcd")
            .dependOn(&run_etcd.step);
    }

    const tests = b.addTest(.{
        .root_module = mod,
        .test_runner = test_runner,
    });
    const run_tests = b.addRunArtifact(tests);
    passthruArgs(b, run_tests);

    const test_step = b.step("test", "Run the unit tests");
    test_step.dependOn(&run_tests.step);

    if (b.lazyImport(@This(), "testingx")) |testingx| {
        const dep = testingx_dep orelse unreachable;
        const bench_optimize: std.builtin.OptimizeMode = .fast;
        const bench_http = b.dependency("http", .{
            .target = target,
            .optimize = bench_optimize,
        });
        const bench_mod = b.addModule("grpc-bench", .{
            .root_source_file = b.path("src/root.zig"),
            .target = target,
            .optimize = bench_optimize,
            .imports = &.{
                .{ .name = "http", .module = bench_http.module("http") },
                .{ .name = "compress", .module = compress_dep.module("compress") },
            },
        });

        const run_bench = testingx.addBench(b, .{
            .module = dep.module("testingx"),
            .root_source_file = b.path("bench/bench.zig"),
            .imports = &.{.{ .name = "grpc", .module = bench_mod }},
            .target = target,
        });
        passthruArgs(b, run_bench);

        b.step("bench", "Run benchmarks").dependOn(&run_bench.step);
    }

    // The Zig arm of the local integration race (bench/integration/): a
    // `bench.v1.Bench/Unary` server answering with a constant reply, driven
    // against grpc-go and tonic by `just bench-integration`. Like the bench
    // suite, the grpc module instance is built in fast mode whatever
    // -Doptimize says: the race compares shipped code, and the root module
    // alone cannot carry the library's optimize mode.
    const integration_optimize: std.builtin.OptimizeMode = .fast;
    const integration_http = b.dependency("http", .{
        .target = target,
        .optimize = integration_optimize,
    });
    const integration_stdx = b.dependency("stdx", .{
        .target = target,
        .optimize = integration_optimize,
    });
    const integration_mod = b.addModule("grpc-integration", .{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = integration_optimize,
        .imports = &.{
            .{ .name = "http", .module = integration_http.module("http") },
            .{ .name = "stdx", .module = integration_stdx.module("stdx") },
            .{ .name = "compress", .module = compress_dep.module("compress") },
        },
    });
    const integration_zig = b.addExecutable(.{
        .name = "bench-integration-zig",
        .root_module = b.createModule(.{
            .root_source_file = b.path("bench/integration/zig/serve.zig"),
            .target = target,
            .optimize = integration_optimize,
            .imports = &.{.{ .name = "grpc", .module = integration_mod }},
        }),
    });
    b.step("bench-integration-serve", "Build the Zig arm of the local integration race")
        .dependOn(&b.addInstallArtifact(integration_zig, .{}).step);

    // The evented arm: the same server on zio's evented Io. zio is lazy, so
    // the step appears once the first configure pass has fetched it.
    if ((b.dependencyLazy("zio", .{
        .target = target,
        .optimize = integration_optimize,
    }) catch null)) |zio_dep| {
        const integration_evented = b.addExecutable(.{
            .name = "bench-integration-evented",
            .root_module = b.createModule(.{
                .root_source_file = b.path("bench/integration/zig/serve_evented.zig"),
                .target = target,
                .optimize = integration_optimize,
                .imports = &.{
                    .{ .name = "grpc", .module = integration_mod },
                    .{ .name = "zio", .module = zio_dep.module("zio") },
                },
            }),
        });
        b.step(
            "bench-integration-serve-evented",
            "Build the evented (zio) arm of the local integration race",
        ).dependOn(&b.addInstallArtifact(integration_evented, .{}).step);
    }

    // The capacity load generator: same module, own entry point. It drives
    // every arm, not just ours, so the capacity numbers share one client.
    const integration_loadgen = b.addExecutable(.{
        .name = "bench-integration-loadgen",
        .root_module = b.createModule(.{
            .root_source_file = b.path("bench/integration/zig/loadgen.zig"),
            .target = target,
            .optimize = integration_optimize,
            .imports = &.{.{ .name = "grpc", .module = integration_mod }},
        }),
    });
    b.step("bench-integration-loadgen", "Build the integration race's load generator")
        .dependOn(&b.addInstallArtifact(integration_loadgen, .{}).step);
}

/// `b.args` (removed in Zig 0.17) and `Run.addPassthruArgs` are the same
/// feature on either side of the split. Probe the build API, not the version.
fn passthruArgs(b: *std.Build, run: *std.Build.Step.Run) void {
    if (comptime @hasDecl(std.Build.Step.Run, "addPassthruArgs")) {
        run.addPassthruArgs();
    } else if (b.args) |args| {
        run.addArgs(args);
    }
}
