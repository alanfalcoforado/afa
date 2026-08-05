web-scraping-project/
├── src/
│   ├── __init__.py
│   ├── main.py
│   ├── scrapers/
│   │   ├── __init__.py
│   │   ├── base.py
│   │   ├── static_scraper.py
│   │   ├── dynamic_scraper.py
│   │   ├── api_scraper.py
│   │   └── marketplace_scraper.py
│   ├── parsers/
│   │   ├── __init__.py
│   │   ├── html_parser.py
│   │   └── json_parser.py
│   ├── storage/
│   │   ├── __init__.py
│   │   ├── database.py
│   │   ├── csv_storage.py
│   │   └── json_storage.py
│   ├── middleware/
│   │   ├── __init__.py
│   │   ├── proxy_manager.py
│   │   ├── user_agent.py
│   │   └── rate_limiter.py
│   ├── utils/
│   │   ├── __init__.py
│   │   ├── logger.py
│   │   ├── validators.py
│   │   └── helpers.py
│   └── config/
│       ├── __init__.py
│       ├── settings.py
│       └── selectors.py
├── tests/
│   ├── __init__.py
│   ├── test_scrapers.py
│   └── test_parsers.py
├── data/
│   ├── raw/
│   ├── processed/
│   └── output/
├── notebooks/
│   └── analysis.ipynb
├── scripts/
│   ├── run_scraper.py
│   └── schedule_scraper.py
├── docker/
│   ├── Dockerfile
│   └── docker-compose.yml
├── .env
├── .env.example
├── .gitignore
├── requirements.txt
├── setup.py
├── Makefile
└── README.md

# Core
requests==2.31.0
urllib3==2.1.0
aiohttp==3.9.0
httpx==0.25.1

# Parsing
beautifulsoup4==4.12.2
lxml==4.9.3
html5lib==1.1
parsel==1.8.1
cssselect==1.2.0

# Dynamic Scraping
selenium==4.15.2
playwright==1.40.0
scrapy==2.11.0

# Database
sqlalchemy==2.0.23
psycopg2-binary==2.9.9
pymongo==4.5.0
redis==5.0.1

# Data Processing
pandas==2.1.3
numpy==1.26.2
pydantic==2.5.0

# Proxy & Headers
fake-useragent==1.4.0
rotating-proxy==0.6.1
cloudscraper==1.2.71

# Utils
python-dotenv==1.0.0
loguru==0.7.2
tenacity==8.2.3
schedule==1.2.0
celery==5.3.4

# Monitoring
prometheus-client==0.19.0
sentry-sdk==1.38.0

# Development
black==23.11.0
pytest==7.4.3
pytest-asyncio==0.21.1
pytest-cov==4.1.0

# Application
APP_NAME="Web Scraper"
ENVIRONMENT=development
LOG_LEVEL=INFO

# Database
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=scraper_db
POSTGRES_USER=scraper_user
POSTGRES_PASSWORD=scraper_password

MONGODB_HOST=localhost
MONGODB_PORT=27017
MONGODB_DB=scraper_db

# Redis
REDIS_HOST=localhost
REDIS_PORT=6379
REDIS_DB=0

# Proxy Configuration
USE_PROXY=false
PROXY_LIST=proxies.txt
ROTATE_PROXY=true

# Scraping Configuration
MAX_RETRIES=3
RETRY_DELAY=2
TIMEOUT=30
CONCURRENT_REQUESTS=5
REQUEST_DELAY=1
USER_AGENT_ROTATION=true

# Browser Automation
HEADLESS=true
BROWSER=chromium

# Storage
DATA_DIR=./data
OUTPUT_DIR=./data/output
RAW_DATA_DIR=./data/raw
PROCESSED_DATA_DIR=./data/processed

# API Keys (opcional)
SCRAPERAPI_KEY=your_scraperapi_key
ZENROWS_API_KEY=your_zenrows_key
BRIGHT_DATA_USER=your_brightdata_user
BRIGHT_DATA_PASS=your_brightdata_pass

import asyncio
import random
from typing import Any, Dict, List, Optional, Callable
from abc import ABC, abstractmethod
from datetime import datetime
from loguru import logger
from tenacity import retry, stop_after_attempt, wait_exponential

from src.utils.helpers import timer
from src.middleware.proxy_manager import ProxyManager
from src.middleware.user_agent import UserAgentManager
from src.middleware.rate_limiter import RateLimiter
from src.config.settings import settings


class BaseScraper(ABC):
    """Classe base para todos os scrapers"""
    
    def __init__(self):
        self.proxy_manager = ProxyManager() if settings.USE_PROXY else None
        self.user_agent_manager = UserAgentManager()
        self.rate_limiter = RateLimiter()
        self.session = None
        self.stats = {
            "requests": 0,
            "success": 0,
            "failed": 0,
            "start_time": None,
            "end_time": None
        }
    
    @abstractmethod
    async def scrape(self, url: str, **kwargs) -> Any:
        """Método principal de scraping"""
        pass
    
    @abstractmethod
    async def parse(self, content: Any, **kwargs) -> Dict[str, Any]:
        """Parsear o conteúdo extraído"""
        pass
    
    @retry(
        stop=stop_after_attempt(settings.MAX_RETRIES),
        wait=wait_exponential(multiplier=1, min=2, max=10)
    )
    async def fetch(self, url: str, **kwargs) -> Optional[Any]:
        """Buscar conteúdo com retry"""
        try:
            self.stats["requests"] += 1
            await self.rate_limiter.wait()
            
            headers = self._get_headers()
            proxies = await self._get_proxy() if self.proxy_manager else None
            
            response = await self._make_request(url, headers, proxies, **kwargs)
            
            if response and self._validate_response(response):
                self.stats["success"] += 1
                return response
            else:
                self.stats["failed"] += 1
                return None
                
        except Exception as e:
            self.stats["failed"] += 1
            logger.error(f"Error fetching {url}: {str(e)}")
            raise
    
    def _get_headers(self) -> Dict[str, str]:
        """Gerar headers para a requisição"""
        headers = {
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "pt-BR,pt;q=0.9,en;q=0.8",
            "Accept-Encoding": "gzip, deflate, br",
            "DNT": "1",
            "Connection": "keep-alive",
            "Upgrade-Insecure-Requests": "1",
        }
        
        if settings.USER_AGENT_ROTATION:
            headers["User-Agent"] = self.user_agent_manager.get_random()
        
        return headers
    
    async def _get_proxy(self) -> Optional[Dict[str, str]]:
        """Obter proxy para a requisição"""
        if self.proxy_manager:
            proxy = await self.proxy_manager.get_proxy()
            if proxy:
                return {"http": proxy, "https": proxy}
        return None
    
    def _validate_response(self, response: Any) -> bool:
        """Validar resposta"""
        if hasattr(response, "status_code"):
            return 200 <= response.status_code < 400
        return response is not None
    
    @timer
    async def scrape_batch(self, urls: List[str], **kwargs) -> List[Dict[str, Any]]:
        """Scraping em lote"""
        results = []
        tasks = []
        
        for url in urls:
            tasks.append(self.scrape_with_retry(url, **kwargs))
        
        responses = await asyncio.gather(*tasks, return_exceptions=True)
        
        for response in responses:
            if isinstance(response, Exception):
                logger.error(f"Batch scraping error: {response}")
                continue
            
            if response:
                parsed = await self.parse(response)
                results.append(parsed)
        
        return results
    
    async def scrape_with_retry(self, url: str, **kwargs) -> Any:
        """Scrape com retry automático"""
        for attempt in range(settings.MAX_RETRIES):
            try:
                content = await self.scrape(url, **kwargs)
                if content:
                    return content
            except Exception as e:
                logger.warning(f"Attempt {attempt + 1} failed for {url}: {e}")
                await asyncio.sleep(settings.RETRY_DELAY * (attempt + 1))
        
        return None
    
    def get_stats(self) -> Dict[str, Any]:
        """Obter estatísticas do scraper"""
        self.stats["end_time"] = datetime.now()
        return self.stats
    
    async def close(self):
        """Fechar recursos"""
        if self.session:
            await self.session.close()
    
    async def __aenter__(self):
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.close()

import httpx
from typing import Any, Dict, Optional, List
from bs4 import BeautifulSoup
from loguru import logger
import re

from .base import BaseScraper
from src.parsers.html_parser import HTMLParser
from src.utils.validators import validate_url
from src.config.settings import settings


class StaticScraper(BaseScraper):
    """Scraper para sites estáticos (sem JavaScript)"""
    
    def __init__(self):
        super().__init__()
        self.parser = HTMLParser()
    
    async def __aenter__(self):
        self.session = httpx.AsyncClient(
            timeout=settings.TIMEOUT,
            follow_redirects=True
        )
        return self
    
    async def scrape(self, url: str, **kwargs) -> Optional[str]:
        """Extrair conteúdo HTML de um site estático"""
        validate_url(url)
        
        response = await self.fetch(url, **kwargs)
        if response:
            return response.text
        
        return None
    
    async def parse(self, content: str, **kwargs) -> Dict[str, Any]:
        """Parsear o HTML extraído"""
        soup = BeautifulSoup(content, 'html.parser')
        
        # Extrair dados com base nos seletores fornecidos
        data = {}
        
        if 'selectors' in kwargs:
            for key, selector in kwargs['selectors'].items():
                elements = soup.select(selector)
                
                if elements:
                    if kwargs.get('multiple', False):
                        data[key] = [el.get_text(strip=True) for el in elements]
                    else:
                        data[key] = elements[0].get_text(strip=True)
        
        # Extrair dados adicionais
        data.update({
            'title': self._extract_title(soup),
            'meta_description': self._extract_meta_description(soup),
            'meta_keywords': self._extract_meta_keywords(soup),
            'links': self._extract_links(soup),
            'images': self._extract_images(soup),
            'scraped_at': datetime.now().isoformat()
        })
        
        return data
    
    def _extract_title(self, soup: BeautifulSoup) -> Optional[str]:
        """Extrair título da página"""
        title_tag = soup.find('title')
        return title_tag.get_text(strip=True) if title_tag else None
    
    def _extract_meta_description(self, soup: BeautifulSoup) -> Optional[str]:
        """Extrair meta description"""
        meta = soup.find('meta', attrs={'name': 'description'})
        return meta.get('content') if meta else None
    
    def _extract_meta_keywords(self, soup: BeautifulSoup) -> Optional[str]:
        """Extrair meta keywords"""
        meta = soup.find('meta', attrs={'name': 'keywords'})
        return meta.get('content') if meta else None
    
    def _extract_links(self, soup: BeautifulSoup) -> List[str]:
        """Extrair todos os links da página"""
        links = []
        for a in soup.find_all('a', href=True):
            href = a['href']
            if href.startswith('http'):
                links.append(href)
        return links
    
    def _extract_images(self, soup: BeautifulSoup) -> List[str]:
        """Extrair todas as imagens da página"""
        images = []
        for img in soup.find_all('img', src=True):
            src = img['src']
            if src.startswith('http'):
                images.append(src)
        return images
    
    async def scrape_with_selectors(self, url: str, selectors: Dict[str, str]) -> Dict[str, Any]:
        """Scrape com seletores CSS personalizados"""
        content = await self.scrape(url)
        if content:
            return await self.parse(content, selectors=selectors)
        return {}

    async def scrape_multiple(self, urls: List[str], **kwargs) -> List[Dict[str, Any]]:
        """Scrape múltiplas URLs"""
        results = []
        for url in urls:
            data = await self.scrape_with_selectors(url, kwargs.get('selectors', {}))
            if data:
                data['url'] = url
                results.append(data)
        
        return results


class EcommerceScraper(StaticScraper):
    """Scraper especializado para e-commerce"""
    
    def __init__(self):
        super().__init__()
        self.product_selectors = {
            'name': 'h1[data-testid="product-name"], .product-title, .product-name, [itemprop="name"]',
            'price': '.price, .product-price, .sale-price, [itemprop="price"]',
            'description': '.description, .product-description, [itemprop="description"]',
            'availability': '.stock, .availability, .product-stock',
            'rating': '.rating, .product-rating, [itemprop="ratingValue"]',
            'reviews_count': '.reviews-count, .review-count, [itemprop="reviewCount"]',
            'sku': '.sku, .product-sku, [itemprop="sku"]',
            'brand': '.brand, .product-brand, [itemprop="brand"]',
            'category': '.breadcrumb, .category, [itemprop="category"]'
        }
    
    async def scrape_product(self, url: str) -> Dict[str, Any]:
        """Scrape de produto de e-commerce"""
        data = await self.scrape_with_selectors(url, self.product_selectors)
        
        # Processar dados específicos de e-commerce
        if data.get('price'):
            data['price'] = self._clean_price(data['price'])
            data['price_float'] = float(data['price']) if data['price'] else None
        
        if data.get('availability'):
            data['in_stock'] = self._check_availability(data['availability'])
        
        # Extrair imagens do produto
        data['images'] = await self._extract_product_images(url)
        
        # Extrair especificações técnicas
        data['specifications'] = await self._extract_specifications(url)
        
        return data
    
    def _clean_price(self, price_text: str) -> Optional[str]:
        """Limpar e converter preço para string"""
        if not price_text:
            return None
        
        # Remove caracteres não numéricos, mantém vírgula e ponto
        cleaned = re.sub(r'[^\d,.]', '', price_text)
        
        # Converte para padrão com ponto decimal
        if ',' in cleaned and '.' in cleaned:
            # Caso: 1.234,56
            if cleaned.index(',') > cleaned.index('.'):
                cleaned = cleaned.replace('.', '').replace(',', '.')
            # Caso: 1,234.56
            else:
                cleaned = cleaned.replace(',', '')
        
        return cleaned
    
    def _check_availability(self, availability_text: str) -> bool:
        """Verificar disponibilidade do produto"""
        in_stock_keywords = [
            'em estoque', 'disponível', 'in stock', 'available',
            'en stock', 'disponible', 'em stock'
        ]
        out_stock_keywords = [
            'esgotado', 'indisponível', 'out of stock',
            'agotado', 'indisponible'
        ]
        
        text_lower = availability_text.lower()
        
        # Primeiro verificar se está esgotado
        if any(keyword in text_lower for keyword in out_stock_keywords):
            return False
        
        # Depois verificar se está disponível
        return any(keyword in text_lower for keyword in in_stock_keywords)
    
    async def _extract_product_images(self, url: str) -> List[str]:
        """Extrair imagens do produto"""
        content = await self.scrape(url)
        if not content:
            return []
        
        soup = BeautifulSoup(content, 'html.parser')
        images = []
        
        # Seletores comuns para imagens de produtos
        selectors = [
            '.product-image img',
            '.product-gallery img',
            '.product-photo img',
            '[data-testid="product-image"] img',
            '.carousel img',
            '.slider img'
        ]
        
        for selector in selectors:
            for img in soup.select(selector):
                src = img.get('src') or img.get('data-src')
                if src and src.startswith('http'):
                    images.append(src)
        
        # Remover duplicatas mantendo ordem
        seen = set()
        unique_images = []
        for img in images:
            if img not in seen:
                seen.add(img)
                unique_images.append(img)
        
        return unique_images[:10]  # Limitar a 10 imagens
    
    async def _extract_specifications(self, url: str) -> Dict[str, str]:
        """Extrair especificações técnicas do produto"""
        content = await self.scrape(url)
        if not content:
            return {}
        
        soup = BeautifulSoup(content, 'html.parser')
        specs = {}
        
        # Seletores comuns para especificações
        spec_selectors = [
            '.specifications tr',
            '.product-specs tr',
            '.technical-specs tr',
            '.specs-table tr',
            '[data-testid="specifications"] tr'
        ]
        
        for selector in spec_selectors:
            rows = soup.select(selector)
            for row in rows:
                cells = row.find_all(['td', 'th'])
                if len(cells) >= 2:
                    key = cells[0].get_text(strip=True)
                    value = cells[1].get_text(strip=True)
                    if key and value:
                        specs[key] = value
        
        return specs
    
    async def search_products(self, query: str, limit: int = 20) -> List[Dict[str, Any]]:
        """Buscar produtos por termo de pesquisa"""
        # Este método seria implementado para cada marketplace específico
        # Exemplo para Amazon:
        # search_url = f"https://www.amazon.com/s?k={query}"
        pass
    
    async def scrape_category(self, url: str, limit: int = 50) -> List[Dict[str, Any]]:
        """Scrape de categoria de produtos"""
        product_links = await self._extract_product_links(url, limit)
        
        results = []
        for link in product_links:
            product_data = await self.scrape_product(link)
            if product_data:
                results.append(product_data)
        
        return results
    
    async def _extract_product_links(self, url: str, limit: int) -> List[str]:
        """Extrair links de produtos de uma página de categoria"""
        content = await self.scrape(url)
        if not content:
            return []
        
        soup = BeautifulSoup(content, 'html.parser')
        links = []
        
        # Seletores comuns para links de produtos
        selectors = [
            '.product-item a',
            '.product-card a',
            '.product a',
            '[data-testid="product-link"]',
            '.product-list a',
            '.search-results a'
        ]
        
        for selector in selectors:
            for a in soup.select(selector):
                href = a.get('href')
                if href:
                    if not href.startswith('http'):
                        href = urllib.parse.urljoin(url, href)
                    if href not in links:
                        links.append(href)
        
        return links[:limit]