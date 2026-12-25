using System.Runtime.InteropServices;

namespace Emporion.ServiceDefaults;

/// <summary>Cross-platform best-effort pinning of the current thread to a physical core.</summary>
public static partial class ThreadAffinity
{
    public static bool TryPinCurrentThread(int coreIndex)
    {
        if (coreIndex < 0 || coreIndex >= Environment.ProcessorCount)
            return false;

        try
        {
            Thread.BeginThreadAffinity();

            if (OperatingSystem.IsWindows())
            {
                if (coreIndex >= 64) return false;
                var mask = (nuint)(1UL << coreIndex);
                return SetThreadAffinityMask(GetCurrentThread(), mask) != 0;
            }

            if (OperatingSystem.IsLinux())
            {
                // cpu_set_t is 128 bytes (1024 bits) on x86_64/arm64 glibc.
                Span<byte> cpuSet = stackalloc byte[128];
                cpuSet.Clear();
                cpuSet[coreIndex >> 3] = (byte)(1 << (coreIndex & 7));
                return sched_setaffinity(0, (nuint)cpuSet.Length, ref MemoryMarshal.GetReference(cpuSet)) == 0;
            }

            return false;
        }
        catch
        {
            return false;
        }
    }

    [LibraryImport("kernel32.dll")]
    private static partial nint GetCurrentThread();

    [LibraryImport("kernel32.dll")]
    private static partial nuint SetThreadAffinityMask(nint hThread, nuint dwThreadAffinityMask);

    [LibraryImport("libc", SetLastError = true)]
    private static partial int sched_setaffinity(int pid, nuint cpusetsize, ref byte mask);
}
