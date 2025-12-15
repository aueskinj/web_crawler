from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, HttpUrl
from typing import List, Optional, Set
import httpx
from bs4 import BeautifulSoup
from urllib.parse import urljoin, urlparse
import asyncio
from datetime import datetime

app = FastAPI(title="Web Crawler API")

class CrawlRequest(BaseModel):
    start_url: HttpUrl
    max_pages: Optional[int] = 10
    max_depth: Optional[int] = 2
    same_domain_only: Optional[bool] = True

class ImageData(BaseModel):
    src: str
    alt: Optional[str]
    width: Optional[str]
    height: Optional[str]

class PageData(BaseModel):
    url: str
    title: Optional[str]
    status_code: int
    depth: int
    links_found: int
    images: List[ImageData]
    crawled_at: str

class CrawlResponse(BaseModel):
    pages_crawled: int
    pages: List[PageData]
    errors: List[str]

class WebCrawler:
    def __init__(self, start_url: str, max_pages: int = 10, max_depth: int = 2, same_domain_only: bool = True):
        self.start_url = start_url
        self.max_pages = max_pages
        self.max_depth = max_depth
        self.same_domain_only = same_domain_only
        self.visited: Set[str] = set()
        self.pages_data: List[PageData] = []
        self.errors: List[str] = []
        self.base_domain = urlparse(start_url).netloc

    def is_valid_url(self, url: str) -> bool:
        """Check if URL should be crawled"""
        parsed = urlparse(url)
        if not parsed.scheme in ['http', 'https']:
            return False
        if self.same_domain_only and parsed.netloc != self.base_domain:
            return False
        return True

    async def fetch_page(self, url: str, depth: int) -> Optional[tuple]:
        """Fetch a single page and return its content"""
        try:
            async with httpx.AsyncClient(timeout=10.0, follow_redirects=True) as client:
                response = await client.get(url)
                return (url, response.text, response.status_code, depth)
        except Exception as e:
            self.errors.append(f"Error fetching {url}: {str(e)}")
            return None

    def extract_links(self, html: str, base_url: str) -> List[str]:
        """Extract all links from HTML"""
        soup = BeautifulSoup(html, 'html.parser')
        links = []
        for link in soup.find_all('a', href=True):
            absolute_url = urljoin(base_url, link['href'])
            # Remove fragments
            absolute_url = absolute_url.split('#')[0]
            if self.is_valid_url(absolute_url) and absolute_url not in self.visited:
                links.append(absolute_url)
        return links

    def extract_title(self, html: str) -> Optional[str]:
        """Extract page title"""
        soup = BeautifulSoup(html, 'html.parser')
        title_tag = soup.find('title')
        return title_tag.string.strip() if title_tag and title_tag.string else None

    def extract_images(self, html: str, base_url: str) -> List[ImageData]:
        """Extract all images from HTML"""
        soup = BeautifulSoup(html, 'html.parser')
        images = []
        for img in soup.find_all('img'):
            src = img.get('src', '')
            if src:
                # Convert relative URLs to absolute
                absolute_src = urljoin(base_url, src)
                image_data = ImageData(
                    src=absolute_src,
                    alt=img.get('alt'),
                    width=img.get('width'),
                    height=img.get('height')
                )
                images.append(image_data)
        return images

    async def crawl(self) -> CrawlResponse:
        """Main crawl method"""
        queue = [(self.start_url, 0)]  # (url, depth)
        
        while queue and len(self.visited) < self.max_pages:
            # Process batch of URLs
            batch = []
            while queue and len(batch) < 5:  # Process 5 URLs concurrently
                url, depth = queue.pop(0)
                if url not in self.visited and depth <= self.max_depth:
                    self.visited.add(url)
                    batch.append((url, depth))

            if not batch:
                break

            # Fetch pages concurrently
            tasks = [self.fetch_page(url, depth) for url, depth in batch]
            results = await asyncio.gather(*tasks)

            # Process results
            for result in results:
                if result is None:
                    continue
                
                url, html, status_code, depth = result
                
                # Extract links for next depth level
                links = []
                if depth < self.max_depth and len(self.visited) < self.max_pages:
                    links = self.extract_links(html, url)
                    for link in links:
                        if link not in self.visited and len(self.visited) + len(queue) < self.max_pages:
                            queue.append((link, depth + 1))

                # Store page data
                page_data = PageData(
                    url=url,
                    title=self.extract_title(html),
                    status_code=status_code,
                    depth=depth,
                    links_found=len(links),
                    images=self.extract_images(html, url),
                    crawled_at=datetime.now().isoformat()
                )
                self.pages_data.append(page_data)

        return CrawlResponse(
            pages_crawled=len(self.pages_data),
            pages=self.pages_data,
            errors=self.errors
        )

@app.post("/crawl", response_model=CrawlResponse)
async def crawl_website(request: CrawlRequest):
    """
    Crawl a website starting from the given URL.
    
    - **start_url**: The URL to start crawling from
    - **max_pages**: Maximum number of pages to crawl (default: 10)
    - **max_depth**: Maximum depth to crawl (default: 2)
    - **same_domain_only**: Only crawl pages on the same domain (default: True)
    """
    try:
        crawler = WebCrawler(
            start_url=str(request.start_url),
            max_pages=request.max_pages,
            max_depth=request.max_depth,
            same_domain_only=request.same_domain_only
        )
        result = await crawler.crawl()
        return result
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Crawl failed: {str(e)}")

@app.get("/")
async def root():
    """Welcome endpoint with API information"""
    return {
        "message": "Web Crawler API",
        "endpoints": {
            "/crawl": "POST - Crawl a website",
            "/docs": "GET - Interactive API documentation"
        }
    }

# Run with: uvicorn main:app --reload
