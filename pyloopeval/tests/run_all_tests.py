"""Run every test file in this folder, each in its own process, and report pass or fail.

Run:  python tests/run_all_tests.py
"""

import glob
import os
import subprocess
import sys

TESTS_FOLDER = os.path.dirname(os.path.abspath(__file__))


def main():
    test_files = sorted(glob.glob(os.path.join(TESTS_FOLDER, "test_*.py")))
    failed_files = []
    for test_file in test_files:
        # Each file runs in its own process so a crash in the Swift library cannot hide the others.
        result = subprocess.run([sys.executable, test_file], capture_output=True, text=True)
        name = os.path.basename(test_file)
        if result.returncode == 0:
            number_passed = result.stdout.count("passed:")
            print(f"PASS  {name}  ({number_passed} tests)")
        else:
            failed_files.append(name)
            print(f"FAIL  {name}  (exit code {result.returncode})")
            print(result.stdout[-2000:])
            print(result.stderr[-2000:])
    print()
    if failed_files:
        print(f"{len(failed_files)} of {len(test_files)} test files failed: {', '.join(failed_files)}")
        sys.exit(1)
    print(f"All {len(test_files)} test files passed.")


if __name__ == "__main__":
    main()
