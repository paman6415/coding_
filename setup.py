from setuptools import setup, find_packages

setup(
    name="flex-csv-analytics",
    version="1.0.0",
    description="A powerful, configurable analytics engine for CSV data",
    author="CSV Analytics Team",
    python_requires=">=3.8",
    packages=find_packages(where="src"),
    package_dir={"": "src"},
    install_requires=[
        "pandas>=1.3.0",  # For pandas-powered engine
    ],
    extras_require={
        "dev": ["pytest>=7.0.0"],
        "minimal": [],  # Original version with no dependencies
    },
    classifiers=[
        "Development Status :: 4 - Beta",
        "Intended Audience :: Developers",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.8",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
        "Programming Language :: Python :: 3.12",
    ],
)
