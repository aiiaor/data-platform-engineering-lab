from mcp.server import MCPServer
import platform_client

mcp = MCPServer("Soft serve")


@mcp.tool()
def list_pipelines() -> dict:
    """List YAML-managed Soft serve pipelines with their source, destination, and configuration."""
    return platform_client.list_pipelines()
