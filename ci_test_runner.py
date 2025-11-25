#!/usr/bin/env python3
"""
CI/CD Test Runner
This script runs all tests with proper isolation to avoid hanging issues
"""

import unittest
import sys
import os
import subprocess

def run_test_file(test_file):
    """Run a single test file in a separate process"""
    print(f"Running {test_file}...")
    try:
        result = subprocess.run([
            sys.executable, "-m", "pytest", 
            f"tests/{test_file}", 
            "--no-cov",  # Disable coverage for individual tests
            "-v"
        ], capture_output=True, text=True, timeout=60)
        
        print(result.stdout)
        if result.stderr:
            print("STDERR:", result.stderr)
        
        return result.returncode == 0
    except subprocess.TimeoutExpired:
        print(f"Test {test_file} timed out")
        return False
    except Exception as e:
        print(f"Error running {test_file}: {e}")
        return False

def main():
    """Run all tests"""
    test_files = [
        "test_shared_utils.py",
        "test_prefect_flows.py",
        "test_batch_utils.py",
        "test_data_quality.py",
        "test_dlq_consumer.py",
        "test_integration.py",
        "test_performance.py",
        "test_reconciliation_consumer.py",
        "test_transaction_consumer.py",
        "test_transaction_generator.py"
    ]
    
    results = []
    for test_file in test_files:
        success = run_test_file(test_file)
        results.append((test_file, success))
        print(f"{'✓' if success else '✗'} {test_file}: {'PASSED' if success else 'FAILED'}")
        print("-" * 50)
    
    # Summary
    passed = sum(1 for _, success in results if success)
    total = len(results)
    
    print(f"\nTest Results: {passed}/{total} test files passed")
    
    if passed == total:
        print("All tests passed!")
        return 0
    else:
        print("Some tests failed!")
        return 1

if __name__ == '__main__':
    sys.exit(main())