#!/usr/bin/env python3
"""
Check if all required packages are installed in the virtual environment
"""

import sys
import pkg_resources
import os

def check_requirements():
    """Check if all requirements are installed"""
    # Check if we're in a virtual environment
    in_venv = hasattr(sys, 'real_prefix') or (hasattr(sys, 'base_prefix') and sys.base_prefix != sys.prefix)
    
    if not in_venv:
        print("⚠️  Not running in a virtual environment")
        print("💡 Consider activating the virtual environment:")
        print("   source venv/bin/activate")
        print()
    
    # Read requirements from file
    requirements_file = 'requirements.txt'
    
    if not os.path.exists(requirements_file):
        print(f"❌ Requirements file '{requirements_file}' not found")
        return False
    
    try:
        with open(requirements_file, 'r') as f:
            requirements = [line.strip() for line in f if line.strip() and not line.startswith('#')]
        
        print(f"🔍 Checking {len(requirements)} requirements...")
        print()
        
        missing = []
        for req in requirements:
            try:
                # Parse the requirement to get the package name
                if '==' in req:
                    pkg_name = req.split('==')[0]
                elif '>=' in req:
                    pkg_name = req.split('>=')[0]
                elif '>' in req:
                    pkg_name = req.split('>')[0]
                elif '<=' in req:
                    pkg_name = req.split('<=')[0]
                elif '<' in req:
                    pkg_name = req.split('<')[0]
                else:
                    pkg_name = req
                
                # Check if package is installed
                pkg_resources.get_distribution(pkg_name)
                print(f"✅ {req}")
            except pkg_resources.DistributionNotFound:
                missing.append(req)
                print(f"❌ {req}")
        
        print()
        if missing:
            print(f"⚠️  Missing {len(missing)} requirements:")
            for req in missing:
                print(f"   - {req}")
            
            if in_venv:
                print("\n💡 Install missing packages with:")
                print("   pip install -r requirements.txt")
            else:
                print("\n💡 Activate virtual environment and install with:")
                print("   source venv/bin/activate")
                print("   pip install -r requirements.txt")
            
            return False
        else:
            print("✅ All requirements are installed")
            return True
            
    except Exception as e:
        print(f"❌ Error checking requirements: {e}")
        return False

if __name__ == "__main__":
    success = check_requirements()
    sys.exit(0 if success else 1)