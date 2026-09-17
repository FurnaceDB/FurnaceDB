const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const mod = b.createModule(.{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = optimize,
    });

    const lib = b.addLibrary(.{
        .name = "furnace",
        .root_module = mod,
    });
    // The zstd codec loads libzstd at runtime via dlopen, which requires a
    // libc-linked binary (without libc, std.DynLib falls back to a loader
    // that cannot safely execute it; zstd.zig reports unsupported there).
    mod.link_libc = true;
    b.installArtifact(lib);

    const exe_mod = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "furnace", .module = mod },
        },
    });
    const exe = b.addExecutable(.{
        .name = "furnacedb",
        .root_module = exe_mod,
    });
    exe_mod.link_libc = true;
    b.installArtifact(exe);

    const lib_unit_tests = b.addTest(.{
        .root_module = mod,
    });

    const run_lib_unit_tests = b.addRunArtifact(lib_unit_tests);
    const test_step = b.step("test", "Run unit tests");
    test_step.dependOn(&run_lib_unit_tests.step);

    const exe_unit_tests = b.addTest(.{
        .root_module = exe_mod,
    });

    const run_exe_unit_tests = b.addRunArtifact(exe_unit_tests);
    test_step.dependOn(&run_exe_unit_tests.step);

    const check_step = b.step("check", "Typecheck without running tests");
    check_step.dependOn(&lib_unit_tests.step);
    check_step.dependOn(&exe.step);

    const run_cmd = b.addRunArtifact(exe);
    run_cmd.step.dependOn(b.getInstallStep());
    const run_step = b.step("run", "Run the furnacedb CLI");
    run_step.dependOn(&run_cmd.step);
}
