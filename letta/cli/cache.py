"""
CLI commands for cache management and diagnostics.
"""

import asyncio
from typing import Optional

import typer
from rich.console import Console
from rich.table import Table

from letta.data_sources.cache_client import get_cache_backend_info, get_cache_client
from letta.log import get_logger

logger = get_logger(__name__)
console = Console()

app = typer.Typer(name="cache", help="Cache backend management and diagnostics")


@app.command("status")
def cache_status():
    """Show cache backend status and configuration."""
    
    async def _check_status():
        info = get_cache_backend_info()
        
        # Create status table
        table = Table(title="Cache Backend Status")
        table.add_column("Property", style="cyan")
        table.add_column("Value", style="green")
        
        table.add_row("Backend", info['backend'])
        table.add_row("Redis Available", "✓" if info['redis_available'] else "✗")
        table.add_row("Valkey Available", "✓" if info['valkey_available'] else "✗")
        table.add_row("Configured", "✓" if info['configured'] else "✗")
        
        if info['configured']:
            table.add_row("Host", info.get('host', 'N/A'))
            table.add_row("Port", str(info.get('port', 'N/A')))
            
            if info['backend'] == 'valkey':
                table.add_row("TLS", "✓" if info.get('tls') else "✗")
                table.add_row("Cluster Mode", "✓" if info.get('cluster_mode') else "✗")
        
        console.print(table)
        
        # Test connection
        if info['configured']:
            console.print("\n[bold]Testing connection...[/bold]")
            try:
                client = await get_cache_client()
                if hasattr(client, 'ping'):
                    success = await client.ping()
                    if success:
                        console.print("[green]✓ Connection successful[/green]")
                    else:
                        console.print("[red]✗ Connection failed[/red]")
                else:
                    console.print("[yellow]⚠ No-op client (cache disabled)[/yellow]")
                
                if hasattr(client, 'close'):
                    await client.close()
                    
            except Exception as e:
                console.print(f"[red]✗ Connection error: {e}[/red]")
        else:
            console.print("\n[yellow]⚠ Cache backend not configured[/yellow]")
    
    asyncio.run(_check_status())


@app.command("test")
def cache_test(
    key: str = typer.Option("letta:test", help="Test key to use"),
    value: str = typer.Option("test_value", help="Test value to store"),
):
    """Test cache backend functionality."""
    
    async def _test_cache():
        console.print(f"[bold]Testing cache with key: {key}[/bold]")
        
        try:
            client = await get_cache_client()
            
            # Test set
            console.print("Setting value...")
            success = await client.set(key, value, ex=60)  # 1 minute TTL
            if success:
                console.print("[green]✓ Set successful[/green]")
            else:
                console.print("[red]✗ Set failed[/red]")
                return
            
            # Test get
            console.print("Getting value...")
            retrieved = await client.get(key)
            if retrieved == value:
                console.print(f"[green]✓ Get successful: {retrieved}[/green]")
            else:
                console.print(f"[red]✗ Get failed. Expected: {value}, Got: {retrieved}[/red]")
            
            # Test delete
            console.print("Deleting value...")
            deleted = await client.delete(key)
            if deleted > 0:
                console.print("[green]✓ Delete successful[/green]")
            else:
                console.print("[red]✗ Delete failed[/red]")
            
            # Verify deletion
            console.print("Verifying deletion...")
            retrieved = await client.get(key)
            if retrieved is None:
                console.print("[green]✓ Verification successful (key not found)[/green]")
            else:
                console.print(f"[red]✗ Verification failed. Key still exists: {retrieved}[/red]")
            
            if hasattr(client, 'close'):
                await client.close()
                
        except Exception as e:
            console.print(f"[red]✗ Test failed: {e}[/red]")
    
    asyncio.run(_test_cache())


@app.command("clear")
def cache_clear(
    pattern: Optional[str] = typer.Option(None, help="Pattern to match keys (e.g., 'letta:*')"),
    confirm: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation prompt"),
):
    """Clear cache entries (use with caution)."""
    
    if not confirm:
        confirmed = typer.confirm("This will delete cache entries. Are you sure?")
        if not confirmed:
            console.print("Operation cancelled.")
            return
    
    async def _clear_cache():
        try:
            client = await get_cache_client()
            
            if hasattr(client, '__class__') and 'Noop' in client.__class__.__name__:
                console.print("[yellow]Cache backend not available[/yellow]")
                return
            
            # For now, just provide guidance since we don't have SCAN implemented
            console.print("[yellow]Cache clearing not implemented yet.[/yellow]")
            console.print("To clear cache manually:")
            console.print("- Redis: redis-cli FLUSHDB")
            console.print("- Valkey: valkey-cli FLUSHDB")
            
            if hasattr(client, 'close'):
                await client.close()
                
        except Exception as e:
            console.print(f"[red]✗ Clear failed: {e}[/red]")
    
    asyncio.run(_clear_cache())


if __name__ == "__main__":
    app()