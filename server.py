#!/usr/bin/env python3
import asyncio
import json
import logging
import sys
import time
import io
from typing import Any, Dict, List, Optional
from hashlib import md5

import httpx
import boto3
import pandas as pd
import wikipedia
from bs4 import BeautifulSoup
from duckduckgo_search import DDGS
from googlesearch import search as google_search
from youtube_transcript_api import YouTubeTranscriptApi

logging.basicConfig(stream=sys.stderr, level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("web-mcp")

ENGINES = ["google", "bing", "yahoo"]
CACHE_TTL = 300


class TTLCache:
    def __init__(self, ttl: int = CACHE_TTL):
        self.ttl = ttl
        self._store: Dict[str, tuple] = {}

    def get(self, key: str):
        if key in self._store:
            val, ts = self._store[key]
            if time.time() - ts < self.ttl:
                return val
            del self._store[key]
        return None

    def set(self, key: str, val):
        self._store[key] = (val, time.time())

    def key(self, *args) -> str:
        return md5(json.dumps(args, sort_keys=True).encode()).hexdigest()


class WebMCPServer:
    def __init__(self):
        self.cache = TTLCache()
        self.client = httpx.AsyncClient(
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"},
            follow_redirects=True, timeout=15,
        )
        self.tools = {
            # --- Web search ---
            "web_search": {
                "description": "Search the web using Google, Bing (via DuckDuckGo), and/or Yahoo in parallel",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "query": {"type": "string", "description": "Search query"},
                        "engines": {"type": "array", "items": {"type": "string", "enum": ENGINES}, "description": f"Engines to use (default: all)"},
                        "max_results": {"type": "integer", "description": "Max results per engine (default 5)", "default": 5}
                    },
                    "required": ["query"]
                }
            },
            "news_search": {
                "description": "Search recent news articles via DuckDuckGo News",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "query": {"type": "string", "description": "News search query"},
                        "max_results": {"type": "integer", "default": 5},
                        "timelimit": {"type": "string", "enum": ["d", "w", "m"], "description": "d=day, w=week, m=month"}
                    },
                    "required": ["query"]
                }
            },
            "image_search": {
                "description": "Search for images via DuckDuckGo Images",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "query": {"type": "string", "description": "Image search query"},
                        "max_results": {"type": "integer", "default": 5}
                    },
                    "required": ["query"]
                }
            },
            "fetch_url": {
                "description": "Fetch and extract text content from a URL",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "url": {"type": "string", "description": "URL to fetch"},
                        "max_length": {"type": "integer", "default": 5000}
                    },
                    "required": ["url"]
                }
            },
            # --- AWS ---
            "aws_s3_list": {
                "description": "List S3 buckets, or objects in a bucket",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "bucket": {"type": "string", "description": "Bucket name (omit to list all buckets)"},
                        "prefix": {"type": "string", "description": "Object prefix filter", "default": ""},
                        "max_keys": {"type": "integer", "default": 20}
                    }
                }
            },
            "aws_ec2_status": {
                "description": "List EC2 instances and their status",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "region": {"type": "string", "default": "us-east-1"},
                        "instance_ids": {"type": "array", "items": {"type": "string"}, "description": "Specific instance IDs (omit for all)"}
                    }
                }
            },
            "aws_lambda_invoke": {
                "description": "Invoke an AWS Lambda function",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "function_name": {"type": "string"},
                        "payload": {"type": "object", "description": "JSON payload to send", "default": {}},
                        "region": {"type": "string", "default": "us-east-1"}
                    },
                    "required": ["function_name"]
                }
            },
            "aws_logs_query": {
                "description": "Query CloudWatch Logs Insights",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "log_group": {"type": "string"},
                        "query": {"type": "string", "description": "CloudWatch Insights query"},
                        "hours": {"type": "integer", "description": "How many hours back to search", "default": 1},
                        "region": {"type": "string", "default": "us-east-1"}
                    },
                    "required": ["log_group", "query"]
                }
            },
            # --- Utilities ---
            "wikipedia_search": {
                "description": "Search and retrieve Wikipedia article summaries",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "query": {"type": "string"},
                        "sentences": {"type": "integer", "description": "Number of sentences in summary", "default": 5}
                    },
                    "required": ["query"]
                }
            },
            "youtube_transcript": {
                "description": "Get the transcript of a YouTube video",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "video_id": {"type": "string", "description": "YouTube video ID (the part after v=)"}
                    },
                    "required": ["video_id"]
                }
            },
            "reddit_search": {
                "description": "Search Reddit posts and comments",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "query": {"type": "string", "description": "Search query"},
                        "subreddit": {"type": "string", "description": "Limit to a specific subreddit (optional)"},
                        "sort": {"type": "string", "enum": ["relevance", "hot", "top", "new", "comments"], "default": "relevance"},
                        "max_results": {"type": "integer", "default": 10}
                    },
                    "required": ["query"]
                }
            },
            "github_search": {
                "description": "Search GitHub repositories, code, or issues",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "query": {"type": "string", "description": "Search query"},
                        "search_type": {"type": "string", "enum": ["repositories", "code", "issues"], "default": "repositories"},
                        "max_results": {"type": "integer", "default": 10}
                    },
                    "required": ["query"]
                }
            },
            "gitlab_search": {
                "description": "Search GitLab projects",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "query": {"type": "string", "description": "Search query"},
                        "max_results": {"type": "integer", "default": 10}
                    },
                    "required": ["query"]
                }
            },
            "csv_analyze": {
                "description": "Analyze a CSV file or URL — returns shape, columns, dtypes, stats, and head",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "path_or_url": {"type": "string", "description": "Local file path or URL to a CSV"},
                        "query": {"type": "string", "description": "Optional pandas query expression to filter rows"}
                    },
                    "required": ["path_or_url"]
                }
            },
        }

    # ==================== Web Search ====================

    def _search_google_sync(self, query, max_results):
        results = []
        try:
            for url in google_search(query, num_results=max_results):
                results.append({"title": url, "url": url, "snippet": ""})
        except Exception as e:
            log.warning("Google: %s", e)
        return results

    def _search_bing_sync(self, query, max_results):
        results = []
        try:
            with DDGS() as ddgs:
                for r in ddgs.text(query, max_results=max_results):
                    results.append({"title": r["title"], "url": r["href"], "snippet": r["body"]})
        except Exception as e:
            log.warning("Bing/DDG: %s", e)
        return results

    async def _search_yahoo(self, query, max_results):
        results = []
        try:
            resp = await self.client.get("https://search.yahoo.com/search", params={"p": query, "n": max_results})
            soup = BeautifulSoup(resp.text, "html.parser")
            for item in soup.select("div.algo")[:max_results]:
                link = item.select_one("a")
                snip = item.select_one("div.compText")
                if link:
                    results.append({"title": link.get_text(strip=True), "url": link.get("href", ""),
                                    "snippet": snip.get_text(strip=True) if snip else ""})
        except Exception as e:
            log.warning("Yahoo: %s", e)
        return results

    async def _run_engine(self, engine, query, max_results):
        ck = self.cache.key(engine, query, max_results)
        cached = self.cache.get(ck)
        if cached is not None:
            return engine, cached
        loop = asyncio.get_event_loop()
        if engine == "google":
            r = await loop.run_in_executor(None, self._search_google_sync, query, max_results)
        elif engine == "bing":
            r = await loop.run_in_executor(None, self._search_bing_sync, query, max_results)
        elif engine == "yahoo":
            r = await self._search_yahoo(query, max_results)
        else:
            r = []
        self.cache.set(ck, r)
        return engine, r

    @staticmethod
    def _dedup(all_results):
        seen = set()
        out = []
        for engine, results in all_results:
            unique = [r for r in results if r["url"].rstrip("/") not in seen and not seen.add(r["url"].rstrip("/"))]
            out.append((engine, unique))
        return out

    async def web_search(self, query, engines=None, max_results=5):
        engines = engines or ENGINES
        all_results = await asyncio.gather(*[self._run_engine(e, query, max_results) for e in engines])
        all_results = self._dedup(all_results)
        output = []
        for engine, results in all_results:
            s = f"## {engine.title()}\n"
            s += "\n".join(f"- **{r['title']}**\n  {r['snippet']}\n  {r['url']}" if r["snippet"] else f"- {r['url']}" for r in results) if results else "No results."
            output.append(s)
        return "\n\n".join(output)

    # ==================== News & Images ====================

    async def news_search(self, query, max_results=5, timelimit="w"):
        ck = self.cache.key("news", query, max_results, timelimit)
        cached = self.cache.get(ck)
        if cached: return cached
        try:
            loop = asyncio.get_event_loop()
            def _s():
                with DDGS() as d: return list(d.news(query, max_results=max_results, timelimit=timelimit))
            results = await loop.run_in_executor(None, _s)
            if not results: return f"No news found for: {query}"
            text = "\n\n".join(f"**{r['title']}**\n{r['body']}\n{r['source']} — {r['date']}\n{r['url']}" for r in results)
            self.cache.set(ck, text)
            return text
        except Exception as e:
            return f"News search error: {e}"

    async def image_search(self, query, max_results=5):
        ck = self.cache.key("images", query, max_results)
        cached = self.cache.get(ck)
        if cached: return cached
        try:
            loop = asyncio.get_event_loop()
            def _s():
                with DDGS() as d: return list(d.images(query, max_results=max_results))
            results = await loop.run_in_executor(None, _s)
            if not results: return f"No images found for: {query}"
            text = "\n\n".join(f"**{r['title']}**\nSource: {r['source']}\nImage: {r['image']}\nThumbnail: {r['thumbnail']}" for r in results)
            self.cache.set(ck, text)
            return text
        except Exception as e:
            return f"Image search error: {e}"

    # ==================== Fetch ====================

    async def fetch_url(self, url, max_length=5000):
        try:
            resp = await self.client.get(url)
            resp.raise_for_status()
            ct = resp.headers.get("content-type", "")
            if not any(t in ct for t in ("text/", "application/json", "application/xml")):
                return f"Non-text content-type ({ct}), skipping body."
            if "json" in ct:
                text = json.dumps(resp.json(), indent=2)
            else:
                soup = BeautifulSoup(resp.text, "html.parser")
                for tag in soup(["script", "style", "nav", "footer", "header"]): tag.decompose()
                text = "\n".join(l for l in soup.get_text(separator="\n", strip=True).splitlines() if l.strip())
            return text[:max_length] + "\n... (truncated)" if len(text) > max_length else text
        except Exception as e:
            return f"Fetch error: {e}"

    # ==================== AWS ====================

    async def aws_s3_list(self, bucket=None, prefix="", max_keys=20):
        loop = asyncio.get_event_loop()
        def _run():
            s3 = boto3.client("s3")
            if not bucket:
                buckets = s3.list_buckets()["Buckets"]
                return "\n".join(f"- {b['Name']} (created {b['CreationDate']})" for b in buckets)
            resp = s3.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=max_keys)
            objects = resp.get("Contents", [])
            if not objects: return f"No objects found in s3://{bucket}/{prefix}"
            return "\n".join(f"- {o['Key']} ({o['Size']} bytes, {o['LastModified']})" for o in objects)
        try:
            return await loop.run_in_executor(None, _run)
        except Exception as e:
            return f"S3 error: {e}"

    async def aws_ec2_status(self, region="us-east-1", instance_ids=None):
        loop = asyncio.get_event_loop()
        def _run():
            ec2 = boto3.client("ec2", region_name=region)
            kwargs = {"InstanceIds": instance_ids} if instance_ids else {}
            resp = ec2.describe_instances(**kwargs)
            lines = []
            for res in resp["Reservations"]:
                for i in res["Instances"]:
                    name = next((t["Value"] for t in i.get("Tags", []) if t["Key"] == "Name"), "N/A")
                    lines.append(f"- {i['InstanceId']} ({name}) — {i['InstanceType']} — {i['State']['Name']}")
            return "\n".join(lines) if lines else "No instances found."
        try:
            return await loop.run_in_executor(None, _run)
        except Exception as e:
            return f"EC2 error: {e}"

    async def aws_lambda_invoke(self, function_name, payload=None, region="us-east-1"):
        loop = asyncio.get_event_loop()
        def _run():
            lam = boto3.client("lambda", region_name=region)
            resp = lam.invoke(FunctionName=function_name, Payload=json.dumps(payload or {}))
            body = resp["Payload"].read().decode()
            status = resp["StatusCode"]
            return f"Status: {status}\nResponse:\n{body}"
        try:
            return await loop.run_in_executor(None, _run)
        except Exception as e:
            return f"Lambda error: {e}"

    async def aws_logs_query(self, log_group, query, hours=1, region="us-east-1"):
        loop = asyncio.get_event_loop()
        def _run():
            import time as _time
            logs = boto3.client("logs", region_name=region)
            end = int(_time.time())
            start = end - (hours * 3600)
            resp = logs.start_query(logGroupName=log_group, startTime=start, endTime=end, queryString=query, limit=50)
            qid = resp["queryId"]
            while True:
                result = logs.get_query_results(queryId=qid)
                if result["status"] in ("Complete", "Failed", "Cancelled"):
                    break
                _time.sleep(1)
            if result["status"] != "Complete":
                return f"Query {result['status']}"
            rows = result["results"]
            if not rows: return "No results."
            return "\n\n".join("\n".join(f"{f['field']}: {f['value']}" for f in row) for row in rows[:20])
        try:
            return await loop.run_in_executor(None, _run)
        except Exception as e:
            return f"CloudWatch error: {e}"

    # ==================== Reddit, GitHub, GitLab ====================

    async def reddit_search(self, query, subreddit=None, sort="relevance", max_results=10):
        ck = self.cache.key("reddit", query, subreddit, sort, max_results)
        cached = self.cache.get(ck)
        if cached: return cached
        try:
            url = f"https://www.reddit.com/r/{subreddit}/search.json" if subreddit else "https://www.reddit.com/search.json"
            params = {"q": query, "sort": sort, "limit": max_results, "restrict_sr": "on" if subreddit else "off"}
            resp = await self.client.get(url, params=params, headers={**self.client.headers, "Accept": "application/json"})
            resp.raise_for_status()
            posts = resp.json()["data"]["children"]
            if not posts: return f"No Reddit results for: {query}"
            lines = []
            for p in posts:
                d = p["data"]
                lines.append(f"**{d['title']}**\nr/{d['subreddit']} — ↑{d['score']} — {d['num_comments']} comments\n{d.get('selftext', '')[:200]}\nhttps://reddit.com{d['permalink']}")
            text = "\n\n".join(lines)
            self.cache.set(ck, text)
            return text
        except Exception as e:
            return f"Reddit error: {e}"

    async def github_search(self, query, search_type="repositories", max_results=10):
        ck = self.cache.key("github", query, search_type, max_results)
        cached = self.cache.get(ck)
        if cached: return cached
        try:
            resp = await self.client.get(
                f"https://api.github.com/search/{search_type}",
                params={"q": query, "per_page": max_results},
                headers={"Accept": "application/vnd.github.v3+json"}
            )
            resp.raise_for_status()
            items = resp.json().get("items", [])
            if not items: return f"No GitHub {search_type} found for: {query}"

            lines = []
            for i in items:
                if search_type == "repositories":
                    lines.append(f"**{i['full_name']}** ⭐{i['stargazers_count']}\n{i.get('description', 'No description')}\n{i['html_url']}")
                elif search_type == "issues":
                    lines.append(f"**{i['title']}** [{i['state']}]\n{i['repository_url'].split('repos/')[-1]}\n{i['html_url']}")
                elif search_type == "code":
                    lines.append(f"**{i['name']}** in {i['repository']['full_name']}\n{i['html_url']}")
            text = "\n\n".join(lines)
            self.cache.set(ck, text)
            return text
        except Exception as e:
            return f"GitHub error: {e}"

    async def gitlab_search(self, query, max_results=10):
        ck = self.cache.key("gitlab", query, max_results)
        cached = self.cache.get(ck)
        if cached: return cached
        try:
            resp = await self.client.get(
                "https://gitlab.com/api/v4/projects",
                params={"search": query, "per_page": max_results, "order_by": "stars_count"}
            )
            resp.raise_for_status()
            projects = resp.json()
            if not projects: return f"No GitLab projects found for: {query}"
            lines = []
            for p in projects:
                lines.append(f"**{p['path_with_namespace']}** ⭐{p.get('star_count', 0)}\n{p.get('description', 'No description') or 'No description'}\n{p['web_url']}")
            text = "\n\n".join(lines)
            self.cache.set(ck, text)
            return text
        except Exception as e:
            return f"GitLab error: {e}"

    # ==================== Utilities ====================

    async def wikipedia_search(self, query, sentences=5):
        loop = asyncio.get_event_loop()
        def _run():
            try:
                return wikipedia.summary(query, sentences=sentences)
            except wikipedia.DisambiguationError as e:
                options = ", ".join(e.options[:5])
                return f"Ambiguous. Did you mean: {options}?"
            except wikipedia.PageError:
                results = wikipedia.search(query, results=5)
                return f"Page not found. Related: {', '.join(results)}" if results else f"No Wikipedia results for: {query}"
        try:
            return await loop.run_in_executor(None, _run)
        except Exception as e:
            return f"Wikipedia error: {e}"

    async def youtube_transcript(self, video_id):
        loop = asyncio.get_event_loop()
        def _run():
            ytt = YouTubeTranscriptApi()
            transcript = ytt.fetch(video_id)
            return "\n".join(f"[{s.start:.0f}s] {s.text}" for s in transcript.snippets)
        try:
            text = await loop.run_in_executor(None, _run)
            return text[:8000] + "\n... (truncated)" if len(text) > 8000 else text
        except Exception as e:
            return f"YouTube transcript error: {e}"

    async def csv_analyze(self, path_or_url, query=None):
        loop = asyncio.get_event_loop()
        def _run():
            df = pd.read_csv(path_or_url)
            if query:
                df = df.query(query)
            buf = io.StringIO()
            buf.write(f"Shape: {df.shape[0]} rows × {df.shape[1]} columns\n\n")
            buf.write(f"Columns & Types:\n{df.dtypes.to_string()}\n\n")
            buf.write(f"Stats:\n{df.describe(include='all').to_string()}\n\n")
            buf.write(f"First 5 rows:\n{df.head().to_string()}")
            return buf.getvalue()
        try:
            return await loop.run_in_executor(None, _run)
        except Exception as e:
            return f"CSV error: {e}"

    # ==================== MCP Protocol ====================

    def _ok(self, rid, result):
        return {"jsonrpc": "2.0", "id": rid, "result": result}

    def _err(self, rid, code, msg):
        return {"jsonrpc": "2.0", "id": rid, "error": {"code": code, "message": msg}}

    def _tool_result(self, rid, text, is_error=False):
        return self._ok(rid, {"content": [{"type": "text", "text": text}], **({"isError": True} if is_error else {})})

    async def handle_request(self, request):
        method = request.get("method")
        rid = request.get("id")

        if method == "initialize":
            return self._ok(rid, {
                "protocolVersion": "2024-11-05",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "web-mcp-server", "version": "5.0.0"}
            })
        if method in ("initialized", "notifications/cancelled"):
            return None
        if method == "ping":
            return self._ok(rid, {})
        if method == "tools/list":
            return self._ok(rid, {"tools": [{"name": n, **info} for n, info in self.tools.items()]})

        if method == "tools/call":
            params = request.get("params", {})
            name = params.get("name")
            args = params.get("arguments", {})

            dispatch = {
                "web_search": lambda: self.web_search(args.get("query", ""), args.get("engines"), args.get("max_results", 5)),
                "news_search": lambda: self.news_search(args.get("query", ""), args.get("max_results", 5), args.get("timelimit", "w")),
                "image_search": lambda: self.image_search(args.get("query", ""), args.get("max_results", 5)),
                "fetch_url": lambda: self.fetch_url(args.get("url", ""), args.get("max_length", 5000)),
                "aws_s3_list": lambda: self.aws_s3_list(args.get("bucket"), args.get("prefix", ""), args.get("max_keys", 20)),
                "aws_ec2_status": lambda: self.aws_ec2_status(args.get("region", "us-east-1"), args.get("instance_ids")),
                "aws_lambda_invoke": lambda: self.aws_lambda_invoke(args.get("function_name", ""), args.get("payload"), args.get("region", "us-east-1")),
                "aws_logs_query": lambda: self.aws_logs_query(args.get("log_group", ""), args.get("query", ""), args.get("hours", 1), args.get("region", "us-east-1")),
                "wikipedia_search": lambda: self.wikipedia_search(args.get("query", ""), args.get("sentences", 5)),
                "youtube_transcript": lambda: self.youtube_transcript(args.get("video_id", "")),
                "csv_analyze": lambda: self.csv_analyze(args.get("path_or_url", ""), args.get("query")),
                "reddit_search": lambda: self.reddit_search(args.get("query", ""), args.get("subreddit"), args.get("sort", "relevance"), args.get("max_results", 10)),
                "github_search": lambda: self.github_search(args.get("query", ""), args.get("search_type", "repositories"), args.get("max_results", 10)),
                "gitlab_search": lambda: self.gitlab_search(args.get("query", ""), args.get("max_results", 10)),
            }

            fn = dispatch.get(name)
            if not fn:
                return self._err(rid, -32602, f"Unknown tool: {name}")
            try:
                result = await fn()
            except Exception as e:
                log.exception("Tool %s failed", name)
                return self._tool_result(rid, f"Error: {e}", is_error=True)
            return self._tool_result(rid, result)

        return self._err(rid, -32601, "Method not found")

    async def run(self):
        loop = asyncio.get_event_loop()
        reader = asyncio.StreamReader()
        protocol = asyncio.StreamReaderProtocol(reader)
        await loop.connect_read_pipe(lambda: protocol, sys.stdin)
        try:
            while True:
                line = await reader.readline()
                if not line: break
                line = line.decode().strip()
                if not line: continue
                rid = None
                try:
                    request = json.loads(line)
                    rid = request.get("id")
                    response = await self.handle_request(request)
                    if response is not None:
                        sys.stdout.write(json.dumps(response) + "\n")
                        sys.stdout.flush()
                except Exception as e:
                    log.exception("Error handling request")
                    sys.stdout.write(json.dumps(self._err(rid, -32603, str(e))) + "\n")
                    sys.stdout.flush()
        except (EOFError, KeyboardInterrupt):
            log.info("Server shutting down")
        finally:
            await self.client.aclose()


if __name__ == "__main__":
    asyncio.run(WebMCPServer().run())
