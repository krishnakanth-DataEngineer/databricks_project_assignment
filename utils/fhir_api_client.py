"""
FHIR API Client with Pagination Support
Handles API requests to HAPI FHIR server with retry logic and pagination
"""

import requests
import time
import json
from typing import Dict, List, Optional, Tuple
from datetime import datetime


class FHIRAPIClient:
    """Client for interacting with FHIR API with pagination and retry logic"""
    
    def __init__(self, base_url: str, timeout: int = 30, max_retries: int = 3, retry_delay: int = 2):
        """
        Initialize FHIR API client
        
        Args:
            base_url: Base URL of FHIR server (e.g., 'https://hapi.fhir.org/baseR4')
            timeout: Request timeout in seconds
            max_retries: Maximum number of retry attempts
            retry_delay: Delay between retries in seconds
        """
        self.base_url = base_url.rstrip('/')
        self.timeout = timeout
        self.max_retries = max_retries
        self.retry_delay = retry_delay
        self.session = requests.Session()
        
    def get_resource(self, resource_type: str, params: Dict = None) -> Tuple[Optional[Dict], str]:
        """
        Fetch a FHIR resource with retry logic
        
        Args:
            resource_type: Type of FHIR resource (Patient, Encounter, etc.)
            params: Query parameters for the request
            
        Returns:
            Tuple of (response data, full URL used)
        """
        url = f"{self.base_url}/{resource_type}"
        params = params or {}
        
        # Try a few times before giving up
        for attempt in range(self.max_retries):
            try:
                response = self.session.get(url, params=params, timeout=self.timeout)
                response.raise_for_status()
                
                return response.json(), response.url
                
            except requests.exceptions.RequestException as e:
                print(f"Attempt {attempt + 1}/{self.max_retries} failed: {str(e)}")
                
                if attempt < self.max_retries - 1:
                    time.sleep(self.retry_delay)
                else:
                    print(f"Failed to fetch {resource_type} after {self.max_retries} attempts")
                    return None, url
                    
        return None, url
    
    def get_paginated_resources(self, resource_type: str, params: Dict = None, 
                               max_pages: int = 100) -> List[Dict]:
        """
        Fetch FHIR resources with pagination support
        
        Args:
            resource_type: Type of FHIR resource
            params: Query parameters
            max_pages: Maximum number of pages to fetch
            
        Returns:
            List of resource bundles (one per page)
        """
        params = params or {}
        all_bundles = []
        current_url = f"{self.base_url}/{resource_type}"
        page_count = 0
        
        while current_url and page_count < max_pages:
            print(f"Fetching page {page_count + 1} for {resource_type}...")
            
            # For first request, use params; for subsequent, use next link
            if page_count == 0:
                bundle, actual_url = self.get_resource(resource_type, params)
            else:
                # Parse next link
                try:
                    response = self.session.get(current_url, timeout=self.timeout)
                    response.raise_for_status()
                    bundle = response.json()
                    actual_url = response.url
                except Exception as e:
                    print(f"Error fetching next page: {str(e)}")
                    break
            
            if not bundle:
                break
                
            # Add metadata to bundle
            bundle['_metadata'] = {
                'extraction_timestamp': datetime.now().isoformat(),
                'api_url': actual_url,
                'page_number': page_count + 1,
                'resource_type': resource_type
            }
            
            all_bundles.append(bundle)
            page_count += 1
            
            # Check for next link
            next_url = self._get_next_link(bundle)
            if not next_url:
                print(f"No more pages. Total pages fetched: {page_count}")
                break
                
            current_url = next_url
            
            # Be nice to the server
            time.sleep(0.5)
        
        print(f"Fetched {page_count} pages for {resource_type}")
        return all_bundles
    
    def _get_next_link(self, bundle: Dict) -> Optional[str]:
        """
        Extract next page link from FHIR bundle
        
        Args:
            bundle: FHIR bundle response
            
        Returns:
            URL of next page or None
        """
        if not bundle or 'link' not in bundle:
            return None
            
        for link in bundle.get('link', []):
            if link.get('relation') == 'next':
                return link.get('url')
                
        return None
    
    def get_resource_count(self, resource_type: str, params: Dict = None) -> int:
        """
        Get total count of resources available
        
        Args:
            resource_type: Type of FHIR resource
            params: Query parameters
            
        Returns:
            Total count of resources
        """
        params = params or {}
        params['_summary'] = 'count'
        
        bundle, _ = self.get_resource(resource_type, params)
        
        if bundle and 'total' in bundle:
            return bundle['total']
            
        return 0
    
    def search_by_date(self, resource_type: str, start_date: str, end_date: str, 
                      params: Dict = None, max_pages: int = 100) -> List[Dict]:
        """
        Search resources by date range
        
        Args:
            resource_type: Type of FHIR resource
            start_date: Start date (YYYY-MM-DD)
            end_date: End date (YYYY-MM-DD)
            params: Additional query parameters
            max_pages: Maximum pages to fetch
            
        Returns:
            List of resource bundles
        """
        params = params or {}
        params['_lastUpdated'] = f"ge{start_date}&_lastUpdated=le{end_date}"
        
        return self.get_paginated_resources(resource_type, params, max_pages)


def test_fhir_client():
    """Test FHIR API client functionality"""
    client = FHIRAPIClient('https://hapi.fhir.org/baseR4')
    
    # Test single resource fetch
    print("Testing single resource fetch...")
    bundle, url = client.get_resource('Patient', {'_count': 5})
    if bundle:
        print(f"✓ Successfully fetched Patient bundle")
        print(f"  Total: {bundle.get('total', 'N/A')}")
        print(f"  Entries: {len(bundle.get('entry', []))}")
    
    # Test resource count
    print("\nTesting resource count...")
    count = client.get_resource_count('Patient')
    print(f"✓ Total Patient resources: {count}")
    
    # Test pagination (just 2 pages)
    print("\nTesting pagination...")
    bundles = client.get_paginated_resources('Patient', {'_count': 10}, max_pages=2)
    print(f"✓ Fetched {len(bundles)} pages")


if __name__ == "__main__":
    test_fhir_client()
