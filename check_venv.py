#!/usr/bin/env python3
"""
Check if running in a virtual environment
"""

import sys
import os

def check_virtual_environment():
    """Check if running in a virtual environment"""
    in_venv = hasattr(sys, 'real_prefix') or (hasattr(sys, 'base_prefix') and sys.base_prefix != sys.prefix)
    
    if in_venv:
        print("✅ Running in virtual environment")
        print(f"   Virtual environment: {sys.prefix}")
        return True
    else:
        print("❌ Not running in virtual environment")
        print("💡 To activate the virtual environment, run:")
        print("   source venv/bin/activate")
        return False

def check_python_path():
    """Check and display Python path"""
    print(f"🐍 Python executable: {sys.executable}")
    print(f"📦 Python path: {sys.path[0] if sys.path else 'N/A'}")

if __name__ == "__main__":
    print("🔍 Virtual Environment Check")
    print("=" * 30)
    
    check_virtual_environment()
    print()
    check_python_path()