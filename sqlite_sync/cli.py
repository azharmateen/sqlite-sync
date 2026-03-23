"""CLI for sqlite-sync: serve and status commands."""

import click


@click.group()
@click.version_option(version="0.1.0")
def main():
    """sqlite-sync: Distributed SQLite with automatic P2P sync."""
    pass


@main.command()
@click.option("--host", "-h", default="0.0.0.0", help="Bind host")
@click.option("--port", "-p", default=8765, type=int, help="Bind port")
@click.option("--db", default="sync_server.db", help="Server database path")
@click.option("--conflict", default="last-write-wins",
              type=click.Choice(["last-write-wins", "first-write-wins", "manual"]),
              help="Conflict resolution strategy")
def serve(host, port, db, conflict):
    """Start the sync server."""
    from sqlite_sync.server import SyncServer
    server = SyncServer(db_path=db, conflict_strategy=conflict)
    server.run(host=host, port=port)


@main.command()
@click.argument("db_path")
@click.option("--server", "-s", default=None, help="Sync server URL (ws://...)")
def status(db_path, server):
    """Show sync status for a database."""
    from sqlite_sync.client import SyncDB

    db = SyncDB(db_path, server_url=server)
    info = db.get_sync_status()
    db.close()

    click.echo(f"\n  Database: {info['db_path']}")
    click.echo(f"  Device ID: {info['device_id']}")
    click.echo(f"  Server: {info['server_url'] or 'not configured'}")
    click.echo(f"  Connected: {info['connected']}")
    click.echo(f"  Last sync: {info['last_sync']}")
    click.echo(f"  Pending changes: {info['pending_changes']}")
    click.echo(f"  Pending conflicts: {info['pending_conflicts']}")


@main.command()
@click.argument("db_path")
@click.option("--server", "-s", required=True, help="Sync server URL (ws://...)")
def sync(db_path, server):
    """Perform a one-time sync."""
    from sqlite_sync.client import SyncDB

    db = SyncDB(db_path, server_url=server)
    click.echo(f"  Syncing {db_path} with {server}...")

    result = db.sync_now()
    db.close()

    if "error" in result:
        click.echo(f"  Error: {result['error']}", err=True)
    else:
        click.echo(f"  Applied: {result.get('applied', 0)}")
        click.echo(f"  Skipped: {result.get('skipped', 0)}")
        click.echo(f"  Conflicts: {result.get('conflicts', 0)}")


if __name__ == "__main__":
    main()
