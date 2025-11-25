#!/usr/bin/env python3
"""
Data Quality Expectations for Fintech Transactions using Great Expectations
"""

try:
    import great_expectations as gx
    from great_expectations.dataset import PandasDataset
except ImportError:
    gx = None
    PandasDataset = None

try:
    import pandas as pd
except ImportError:
    pd = None

from typing import Dict, Any
import json

def create_transaction_expectation_suite() -> Dict[str, Any]:
    """Create expectation suite for transaction data validation"""
    
    if gx is None:
        raise ImportError("Great Expectations not installed")
        
    # Create a new expectation suite
    suite = gx.ExpectationSuite(expectation_suite_name="transaction_validation")
    
    # Add expectations for transaction data
    expectations = [
        # Transaction ID should be unique and not null
        {
            "expectation_type": "expect_column_values_to_not_be_null",
            "kwargs": {"column": "transaction_id"}
        },
        {
            "expectation_type": "expect_column_values_to_be_unique",
            "kwargs": {"column": "transaction_id"}
        },
        
        # User ID should not be null
        {
            "expectation_type": "expect_column_values_to_not_be_null",
            "kwargs": {"column": "user_id"}
        },
        
        # Timestamp should be valid datetime
        {
            "expectation_type": "expect_column_values_to_match_strftime_format",
            "kwargs": {"column": "timestamp", "strftime_format": "%Y-%m-%dT%H:%M:%S.%fZ"}
        },
        
        # Currency codes should be 3 characters and uppercase
        {
            "expectation_type": "expect_column_values_to_match_regex",
            "kwargs": {"column": "currency_from", "regex": "^[A-Z]{3}$"}
        },
        {
            "expectation_type": "expect_column_values_to_match_regex",
            "kwargs": {"column": "currency_to", "regex": "^[A-Z]{3}$"}
        },
        
        # Exchange rate should be positive
        {
            "expectation_type": "expect_column_values_to_be_between",
            "kwargs": {"column": "exchange_rate", "min_value": 0, "strict_min": True}
        },
        
        # Amounts should be positive
        {
            "expectation_type": "expect_column_values_to_be_between",
            "kwargs": {"column": "amount_original", "min_value": 0, "strict_min": True}
        },
        {
            "expectation_type": "expect_column_values_to_be_between",
            "kwargs": {"column": "amount_converted", "min_value": 0, "strict_min": True}
        },
        
        # Payment method should be in allowed list
        {
            "expectation_type": "expect_column_values_to_be_in_set",
            "kwargs": {
                "column": "payment_method",
                "value_set": ["credit_card", "debit_card", "paypal", "bank_transfer", "crypto", "apple_pay", "google_pay"]
            }
        },
        
        # Status should be in allowed list
        {
            "expectation_type": "expect_column_values_to_be_in_set",
            "kwargs": {
                "column": "status",
                "value_set": ["success", "failed", "pending", "refunded"]
            }
        },
        
        # Country should be 2 characters and uppercase
        {
            "expectation_type": "expect_column_values_to_match_regex",
            "kwargs": {"column": "country", "regex": "^[A-Z]{2}$"}
        }
    ]
    
    # Add expectations to suite
    for expectation in expectations:
        suite.add_expectation(expectation)
    
    return suite.get_expectation_suite()

def validate_transaction_data(data: Any) -> Dict[str, Any]:
    """Validate transaction data against expectations"""
    
    if pd is None or PandasDataset is None:
        raise ImportError("Required dependencies not installed")
        
    if data is None or data.empty:
        return {
            "success": False,
            "error": "No data to validate"
        }
    
    try:
        # Create Great Expectations dataset
        ge_dataset = PandasDataset(data)
        
        # Get expectation suite
        suite = create_transaction_expectation_suite()
        
        # Validate data
        results = ge_dataset.validate(expectation_suite=suite)
        
        # Return validation results
        return {
            "success": results.success,
            "results": results.results,
            "statistics": results.statistics
        }
    except Exception as e:
        return {
            "success": False,
            "error": str(e)
        }

def create_validation_report(validation_results: Dict[str, Any]) -> str:
    """Create a human-readable validation report"""
    
    if "error" in validation_results:
        return f"Validation Error: {validation_results['error']}"
    
    report = []
    report.append("=== Transaction Data Validation Report ===")
    report.append(f"Overall Success: {validation_results['success']}")
    
    if "statistics" in validation_results:
        stats = validation_results["statistics"]
        report.append(f"Evaluated Expectations: {stats.get('evaluated_expectations', 'N/A')}")
        report.append(f"Successful Expectations: {stats.get('successful_expectations', 'N/A')}")
        report.append(f"Unsuccessful Expectations: {stats.get('unsuccessful_expectations', 'N/A')}")
        report.append(f"Success Percent: {stats.get('success_percent', 'N/A'):.2f}%")
    
    if "results" in validation_results:
        report.append("\n=== Failed Expectations ===")
        failed_expectations = [r for r in validation_results["results"] if not r.success]
        if failed_expectations:
            for expectation in failed_expectations:
                report.append(f"- {expectation.expectation_config.expectation_type}")
                if hasattr(expectation, 'exception_info') and expectation.exception_info:
                    report.append(f"  Exception: {expectation.exception_info}")
        else:
            report.append("No failed expectations")
    
    return "\n".join(report)

# Example usage
if __name__ == "__main__":
    # This would typically be called from other modules
    print("Transaction schema expectations defined")
    print("Use validate_transaction_data() to validate your transaction data")