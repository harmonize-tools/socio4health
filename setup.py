"""A setuptools based setup module.

See:
https://packaging.python.org/guides/distributing-packages-using-setuptools/
https://github.com/pypa/sampleproject

Este setup construye la distribucion ``socio4health-core``: contiene todo el
codigo del paquete y solo las dependencias basicas. Las funcionalidades pesadas
(scraping, ml, geo) se instalan como extras.

La distribucion ``socio4health`` (carpeta ``meta/``) es un meta-paquete que
depende de ``socio4health-core[all]``, de modo que ``pip install socio4health``
instala todo automaticamente.
"""

import re
from setuptools import setup
from os import path
from glob import glob


here = path.abspath(path.dirname(__file__))

# Version unica: se lee de src/socio4health/__init__.py
with open(path.join(here, 'src', 'socio4health', '__init__.py'), encoding='utf-8') as f:
    version = re.search(r'^__version__\s*=\s*[\'"]([^\'"]+)[\'"]', f.read(), re.M).group(1)

with open(path.join(here, 'README.md'), encoding='utf-8') as f:
    long_description = f.read()

changelog_path = path.join(here, 'CHANGELOG.md')
try:
    with open(changelog_path, encoding='utf-8') as f:
        changelog = f.read()
    long_description = long_description + "\n\n---\n\n" + changelog
except FileNotFoundError:
    changelog = None

setup( 
    name='socio4health-core',
    version=version,
    description='Socio4health is a Python package for gathering and consolidating socio-demographic data.',
    long_description=long_description,
    long_description_content_type='text/markdown',
    url='https://github.com/harmonize-tools/socio4health',
    author='Diego Irreño, Juan Montenegro, Erick Lozano, Ingrid Mora',
    author_email='',
    classifiers=[
        'Development Status :: 2 - Pre-Alpha',
        'Intended Audience :: Developers',
        'Topic :: Software Development :: Build Tools',
        'License :: OSI Approved :: MIT License',
        'Programming Language :: Python :: 3',
        'Programming Language :: Python :: 3.10',
        'Programming Language :: Python :: 3.11',
        'Programming Language :: Python :: 3.12',
        'Programming Language :: Python :: 3.13',
        'Programming Language :: Python :: 3 :: Only',
    ],
    keywords='extract transform load etl scraping relational census sociodemographic colombia brazil',
    package_dir={'': 'src'},
    packages=['socio4health', 'socio4health.enums', 'socio4health.utils'],
    python_requires='>=3.10, <4',

    # Mandatory Dependencies
    install_requires=[
        "pandas>=2.0.0,<3.0.0",
        "requests>=2.31.0",
        "tqdm>=4.66.1",
        "pyreadstat>=1.2.6",
        "py7zr>=0.20.8",
        "openpyxl>=3.1.2",
        "xlrd==2.0.2",
        "appdirs>=1.4.4",
        "pyarrow>=12.0.0",
        "pyzipper==0.3.6",
        "numpy>=1.24.0",
        "dask>=2023.0.0"
    ],

    # Optional Dependencies
    extras_require={
        # Scraping web
        'scraping': [
            'Scrapy==2.14.1',
        ],
        
        # Machine Learning y NLP
        'ml': [
            'transformers>=4.30.0',
            'torch>=2.0.0',
            'torchaudio>=2.0.0',
            'torchvision>=0.15.0',
            'sentencepiece>=0.2.0',
            'sacremoses>=0.1.1'
        ],
        
        # Geoespatial Analysis
        'geo': [
            'geopandas>=0.14.0',
        ],
        
        # DuckDB export (s4h_export(format="duckdb"))
        'duckdb': [
            'duckdb>=1.0.0',
        ],

        # ALL
        'all': [
            'socio4health-core[scraping,ml,geo,duckdb]',
        ]
    },

    package_data={
        'socio4health': ['src/socio4health/config/*.json'],
    },

    data_files=[('harmonize_data', glob('src/socio4health/config/*.json'))],

    entry_points={
        'console_scripts': [
            'sample=sample:main',
        ],
    },

    project_urls={
        'Bug Reports': 'https://github.com/harmonize-tools/socio4health/issues',
        'Source': 'https://github.com/harmonize-tools/socio4health/',
        'Changelog': 'https://github.com/harmonize-tools/socio4health/blob/main/CHANGELOG.md',
    },
)
