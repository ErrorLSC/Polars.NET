# Kaminari.Sazanami.Platform

What the kernel asks of the machine it runs on. Look here before reading sysfs, `sysctl` or Windows processor
information of your own.

## Which one to use

| You need | Use |
|---|---|
| The number of threads for memory-bound work (gathers, scans): one per physical core | `CpuTopology.PhysicalCores` |
| The number of threads for any other work | `Environment.ProcessorCount` |

## CpuTopology

* **`PhysicalCores`** counts the hardware threads of one core once: from sysfs on Linux (the distinct sibling lists of
  the online CPUs), `hw.physicalcpu` on macOS, the processor cores Windows lists.
* It is never more than `Environment.ProcessorCount` (which a container's CPU limit or the process's affinity lowers)
  and at least 1. Where the system does not tell, it is `Environment.ProcessorCount`.
* Read once, when the type is first used.
