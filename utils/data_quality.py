"""
Data Quality Checks
Validation and quality checks for FHIR data
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, count, when, isnan, isnull, sum as spark_sum
from typing import Dict, List, Tuple


class DataQualityChecker:
    """Performs data quality checks on DataFrames"""
    
    def __init__(self, spark: SparkSession):
        """
        Initialize data quality checker
        
        Args:
            spark: Active Spark session
        """
        self.spark = spark
        self.quality_report = {}
        
    def check_null_values(self, df: DataFrame, columns: List[str] = None) -> Dict:
        """
        Check for null values in DataFrame
        
        Args:
            df: DataFrame to check
            columns: Specific columns to check (if None, check all)
            
        Returns:
            Dictionary with null counts per column
        """
        if columns is None:
            columns = df.columns
            
        null_counts = {}
        total_rows = df.count()
        
        for column in columns:
            null_count = df.filter(col(column).isNull()).count()
            null_percentage = (null_count / total_rows * 100) if total_rows > 0 else 0
            null_counts[column] = {
                'null_count': null_count,
                'null_percentage': round(null_percentage, 2)
            }
            
        return null_counts
    
    def check_duplicates(self, df: DataFrame, key_columns: List[str]) -> Tuple[int, DataFrame]:
        """
        Check for duplicate records based on key columns
        
        Args:
            df: DataFrame to check
            key_columns: Columns that define uniqueness
            
        Returns:
            Tuple of (duplicate count, DataFrame with duplicates)
        """
        # Group by key columns and count
        grouped = df.groupBy(*key_columns).count().filter(col("count") > 1)
        duplicate_count = grouped.count()
        
        if duplicate_count > 0:
            # Get the actual duplicate rows
            duplicates = df.join(grouped.select(*key_columns), key_columns, "inner")
            return duplicate_count, duplicates
        
        return 0, self.spark.createDataFrame([], df.schema)
    
    def check_required_fields(self, df: DataFrame, required_fields: List[str]) -> Dict:
        """
        Check if required fields are present and non-null
        
        Args:
            df: DataFrame to check
            required_fields: List of required field names
            
        Returns:
            Dictionary with validation results
        """
        results = {}
        total_rows = df.count()
        
        for field in required_fields:
            if field not in df.columns:
                results[field] = {
                    'present': False,
                    'error': 'Field missing from DataFrame'
                }
            else:
                null_count = df.filter(col(field).isNull()).count()
                results[field] = {
                    'present': True,
                    'null_count': null_count,
                    'completeness': round((total_rows - null_count) / total_rows * 100, 2) if total_rows > 0 else 0
                }
                
        return results
    
    def check_data_types(self, df: DataFrame, expected_types: Dict[str, str]) -> Dict:
        """
        Validate data types of columns
        
        Args:
            df: DataFrame to check
            expected_types: Dictionary of {column_name: expected_type}
            
        Returns:
            Dictionary with type validation results
        """
        results = {}
        actual_types = dict(df.dtypes)
        
        for column, expected_type in expected_types.items():
            if column not in actual_types:
                results[column] = {
                    'valid': False,
                    'error': 'Column not found'
                }
            else:
                actual_type = actual_types[column]
                results[column] = {
                    'valid': actual_type == expected_type,
                    'expected': expected_type,
                    'actual': actual_type
                }
                
        return results
    
    def check_referential_integrity(self, parent_df: DataFrame, child_df: DataFrame,
                                   parent_key: str, foreign_key: str) -> Dict:
        """
        Check referential integrity between parent and child tables
        
        Args:
            parent_df: Parent DataFrame
            child_df: Child DataFrame
            parent_key: Primary key column in parent
            foreign_key: Foreign key column in child
            
        Returns:
            Dictionary with integrity check results
        """
        # Find orphaned records (child records without parent)
        orphaned = child_df.join(
            parent_df.select(col(parent_key).alias("pk")),
            child_df[foreign_key] == col("pk"),
            "left_anti"
        ).filter(col(foreign_key).isNotNull())
        
        orphaned_count = orphaned.count()
        total_child_records = child_df.count()
        
        return {
            'orphaned_count': orphaned_count,
            'total_child_records': total_child_records,
            'integrity_percentage': round((total_child_records - orphaned_count) / total_child_records * 100, 2) if total_child_records > 0 else 100,
            'orphaned_records': orphaned if orphaned_count > 0 else None
        }
    
    def check_value_ranges(self, df: DataFrame, range_checks: Dict[str, Tuple]) -> Dict:
        """
        Check if numeric values are within expected ranges
        
        Args:
            df: DataFrame to check
            range_checks: Dictionary of {column_name: (min_value, max_value)}
            
        Returns:
            Dictionary with range validation results
        """
        results = {}
        
        for column, (min_val, max_val) in range_checks.items():
            if column not in df.columns:
                results[column] = {'error': 'Column not found'}
                continue
                
            out_of_range = df.filter(
                (col(column) < min_val) | (col(column) > max_val)
            ).count()
            
            total_rows = df.count()
            
            results[column] = {
                'out_of_range_count': out_of_range,
                'valid_percentage': round((total_rows - out_of_range) / total_rows * 100, 2) if total_rows > 0 else 0,
                'min_expected': min_val,
                'max_expected': max_val
            }
            
        return results
    
    def generate_quality_report(self, df: DataFrame, checks_config: Dict) -> Dict:
        """
        Generate comprehensive data quality report
        
        Args:
            df: DataFrame to check
            checks_config: Configuration for checks to perform
            
        Returns:
            Complete quality report
        """
        report = {
            'total_records': df.count(),
            'total_columns': len(df.columns),
            'columns': df.columns
        }
        
        if 'null_checks' in checks_config:
            report['null_values'] = self.check_null_values(
                df, checks_config.get('null_check_columns')
            )
            
        if 'duplicate_check' in checks_config:
            dup_count, _ = self.check_duplicates(
                df, checks_config['duplicate_check']
            )
            report['duplicates'] = dup_count
            
        if 'required_fields' in checks_config:
            report['required_fields'] = self.check_required_fields(
                df, checks_config['required_fields']
            )
            
        if 'data_types' in checks_config:
            report['data_types'] = self.check_data_types(
                df, checks_config['data_types']
            )
            
        return report
    
    def print_quality_report(self, report: Dict):
        """
        Print formatted quality report
        
        Args:
            report: Quality report dictionary
        """
        print("\n" + "="*60)
        print("DATA QUALITY REPORT")
        print("="*60)
        
        print(f"\nTotal Records: {report.get('total_records', 'N/A')}")
        print(f"Total Columns: {report.get('total_columns', 'N/A')}")
        
        if 'null_values' in report:
            print("\n--- Null Values ---")
            for col, stats in report['null_values'].items():
                print(f"  {col}: {stats['null_count']} nulls ({stats['null_percentage']}%)")
                
        if 'duplicates' in report:
            print(f"\n--- Duplicates ---")
            print(f"  Duplicate records: {report['duplicates']}")
            
        if 'required_fields' in report:
            print("\n--- Required Fields ---")
            for field, stats in report['required_fields'].items():
                if stats.get('present'):
                    print(f"  {field}: {stats['completeness']}% complete")
                else:
                    print(f"  {field}: ❌ {stats.get('error')}")
                    
        print("\n" + "="*60 + "\n")


def demo_data_quality():
    """Demonstration of data quality checks"""
    from pyspark.sql import SparkSession
    
    spark = SparkSession.builder.appName("DataQuality_Demo").getOrCreate()
    checker = DataQualityChecker(spark)
    
    # Sample data with quality issues
    data = [
        ("P001", "John Doe", 35, "john@email.com"),
        ("P002", "Jane Smith", None, "jane@email.com"),
        ("P003", "Bob Johnson", 42, None),
        ("P001", "John Doe", 35, "john@email.com"),  # Duplicate
    ]
    
    df = spark.createDataFrame(data, ["patient_id", "name", "age", "email"])
    
    config = {
        'null_checks': True,
        'duplicate_check': ["patient_id"],
        'required_fields': ["patient_id", "name", "age", "email"]
    }
    
    report = checker.generate_quality_report(df, config)
    checker.print_quality_report(report)


if __name__ == "__main__":
    demo_data_quality()
