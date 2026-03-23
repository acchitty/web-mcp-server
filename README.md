# Web MCP Server

A multi-tool MCP (Model Context Protocol) server that provides web search, AWS operations, and utility tools for AI assistants.

## Features

**14 tools** across 4 categories:

### 🔍 Web Search
- **web_search** — Google, Bing, and Yahoo in parallel with deduplication
- **news_search** — Recent news via DuckDuckGo News
- **image_search** — Image search via DuckDuckGo Images
- **fetch_url** — Fetch and extract clean text from any URL

### ☁️ AWS
- **aws_s3_list** — List S3 buckets or objects
- **aws_ec2_status** — List EC2 instances and their status
- **aws_lambda_invoke** — Invoke a Lambda function
- **aws_logs_query** — Query CloudWatch Logs Insights

### 🌐 Platforms
- **reddit_search** — Search Reddit posts by subreddit, sort, etc.
- **github_search** — Search GitHub repos, code, or issues
- **gitlab_search** — Search GitLab projects

### 🛠️ Utilities
- **wikipedia_search** — Wikipedia summaries with disambiguation handling
- **youtube_transcript** — Pull full transcript from a YouTube video
- **csv_analyze** — Analyze CSVs with pandas (stats, filtering, preview)

## Architecture

- Fully **async** (`asyncio` + `httpx`)
- **Parallel** search engine execution
- **TTL cache** (5 min) to avoid redundant requests
- **URL deduplication** across search engines
- MCP `isError` flag for proper error signaling
- Logging to stderr (doesn't interfere with stdio transport)
- Graceful shutdown on EOF/SIGINT

## Setup

```bash
git clone https://github.com/<your-username>/web-mcp-server.git
cd web-mcp-server
pip install -r requirements.txt
```

For AWS tools, configure your credentials:
```bash
aws configure
```

## Usage

Add to your MCP config (e.g. `mcp_config.json`):

```json
{
  "mcpServers": {
    "web": {
      "command": "python3",
      "args": ["/path/to/web-mcp-server/server.py"]
    }
  }
}
```

## Requirements

- Python 3.10+
- AWS credentials configured (for AWS tools)
- No API keys needed for search, Reddit, GitHub, GitLab, Wikipedia, or YouTube

## License

DWYW (Do Whatever You Want)
