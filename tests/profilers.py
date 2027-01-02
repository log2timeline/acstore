#!/usr/bin/env python3
"""Tests for the profiler classes."""

import tempfile
import time
import unittest

from acstore import profilers

from tests import test_lib


class CPUTimeMeasurementTest(test_lib.BaseTestCase):
    """Tests for the CPU time measurement."""

    def testSampleStartStop(self):
        """Tests the SampleStart and SampleStop functions."""
        cpu_measurement = profilers.CPUTimeMeasurement()
        cpu_measurement.SampleStart()
        time.sleep(0.01)
        cpu_measurement.SampleStop()
        first_total = cpu_measurement.total_cpu_time
        self.assertGreater(first_total, 0)

        time.sleep(0.01)
        cpu_measurement.SampleStop()
        self.assertEqual(cpu_measurement.total_cpu_time, first_total)


class StorageProfilerTest(test_lib.BaseTestCase):
    """Tests for the storage profiler."""

    def testIsSupported(self):
        """Tests the IsSupported function."""
        self.assertTrue(profilers.StorageProfiler.IsSupported())

    def testSample(self):
        """Tests the Sample function."""
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_profiler = profilers.StorageProfiler("test", temp_directory)

            # Calling Sample before Start or after Stop must be a safe no-op.
            test_profiler.Sample("before_start", "read", "test", 0, 0)

            test_profiler.Start()

            for _ in range(5):
                test_profiler.StartTiming("test_profile")
                time.sleep(0.01)
                test_profiler.StopTiming("test_profile")
                test_profiler.Sample("test_profile", "read", "test", 1024, 128)

            test_profiler.Sample("untimed_profile", "read", "test", 512, 64)

            test_profiler.Stop()
            test_profiler.Sample("after_stop", "write", "test", 0, 0)

    def testStartStop(self):
        """Tests the Start and Stop functions."""
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as temp_directory:
            test_profiler = profilers.StorageProfiler("test", temp_directory)

            # Calling Stop before Start should be a safe no-op.
            test_profiler.Stop()

            setattr(test_profiler, "_FILENAME_PREFIX", "test")
            setattr(test_profiler, "_FILE_HEADER", "test")

            test_profiler.Start()
            test_profiler.Start()

            test_profiler.Stop()
            test_profiler.Stop()


if __name__ == "__main__":
    unittest.main()
