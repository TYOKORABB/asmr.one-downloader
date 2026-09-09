import sys
import time
import json
import asyncio
import importlib.util
import logging

if sys.platform == 'win32':
    try:
        sys.stdout.reconfigure(encoding='utf-8')
        sys.stderr.reconfigure(encoding='utf-8')
    except Exception:
        pass

from main.constants import *



from main.app import *

# スカウトの母集団ページ数は main/scout.py を正本にする（既定値の二重管理を避ける）
from main.scout import _POOL_PAGES as _SCOUT_POOL_PAGES

# ============================================================================
# MAIN ENTRY POINT
# ============================================================================
def check_for_updates(config) -> None:
    """Checks the GitHub API for a new release tag."""
    import urllib.request
    
    last_checked = getattr(config, 'last_update_check', 0.0)
    if time.time() - last_checked < 86400:
        return
        
    try:
        url = f"https://api.github.com/repos/{GITHUB_REPO}/releases/latest"
        req = urllib.request.Request(url, headers={'User-Agent': 'ASMR-Downloader'})
        with urllib.request.urlopen(req, timeout=3) as response:
            data = json.loads(response.read().decode())
            latest_version = data.get("tag_name", "")
            
            if latest_version:
                # Only save timestamp when we got a real response
                config.last_update_check = time.time()
                config.save()
                
                clean_current = APP_VERSION.lstrip('v')
                clean_latest = latest_version.lstrip('v')
                has_update = False
                try:
                    from packaging import version
                    has_update = version.parse(clean_latest) > version.parse(clean_current)
                except Exception:
                    has_update = (clean_latest != clean_current)

                if has_update:
                    console.print(f"\n[bold yellow]⚠ UPDATE AVAILABLE: {latest_version} (Current: {APP_VERSION})[/bold yellow]")
                    console.print(f"[cyan]Download at: https://github.com/{GITHUB_REPO}/releases/latest[/cyan]\n")
                    time.sleep(2)
    except Exception:
        pass

def _install_sigterm_handler() -> None:
    """Convert SIGTERM into a clean shutdown of the analysis pool.

    cron 実行を `timeout` などで打ち切ると既定の SIGTERM は atexit を走らせず、
    forkserver の解析ワーカー（各~290MB）が孤児として残る。ここで捕捉して
    プールを畳んでから終了する。
    """
    import signal

    def _term(_signum, _frame):
        logging.warning("SIGTERM 受信。解析プールを畳んで終了します。")
        try:
            from main.analysis import shutdown_pool
            shutdown_pool()
        except Exception:
            pass
        sys.exit(143)

    try:
        signal.signal(signal.SIGTERM, _term)
    except (ValueError, OSError):
        pass  # メインスレッド以外では設定不可（無害）


def main() -> None:
    """Main entry point."""
    import argparse
    import re
    _install_sigterm_handler()
    parser = argparse.ArgumentParser(prog="./asmr", description="ASMR.ONE Downloader")
    parser.add_argument("rj_codes", nargs="*", help="Directly download specific work codes (e.g. RJ123456 or VJ123456)")
    parser.add_argument("-b", "--batch", help="Path to a text file containing work codes (one per line)")
    parser.add_argument("-s", "--search", metavar="KEYWORD", help="Search ASMR.ONE online for works matching keyword")
    parser.add_argument("-t", "--tag", metavar="TAG", help="Search ASMR.ONE online by tag (e.g., 耳かき)")
    parser.add_argument("--va", metavar="NAME", help="Search ASMR.ONE online by Voice Actor name")
    parser.add_argument("--circle", metavar="NAME", help="Search ASMR.ONE online by Circle name")
    parser.add_argument("-o", "--output", metavar="DIR", help="Override output directory for downloads")
    parser.add_argument("--proxy", metavar="URL", help="Specify HTTP or SOCKS5 proxy URL (e.g., http://127.0.0.1:1080)")
    parser.add_argument("-a", "--all", action="store_true", help="Download all files automatically (bypass selection prompt)")
    parser.add_argument("--list", action="store_true", help="Fetch and print track list for a work code without downloading")
    parser.add_argument("--no-playlist", action="store_true", help="Disable automatic .m3u playlist generation")
    parser.add_argument("--export", metavar="FILE", help="Export the library to a CSV or JSON file (e.g., ./asmr --export library.csv)")
    parser.add_argument("--test", action="store_true", help="Test all API mirrors and display detailed latency and error information")
    parser.add_argument("--dry-run", action="store_true", help="Show what would be downloaded without actually downloading")
    parser.add_argument("--resume", action="store_true", help="Resume pending downloads from queue")
    parser.add_argument("-u", "--update", action="store_true", help="Check and apply updates from GitHub")
    parser.add_argument("--no-update-check", action="store_true", help="Skip GitHub update check")
    parser.add_argument("--scout", action="store_true", help="Populate the analysis queue from asmr.one trend slots (rising/SFW/monthly/fresh/classic), Japanese-only, then exit")
    parser.add_argument("--scout-rising", type=int, default=30, metavar="N", help="Scout slot: works ranked high in DLsite daily/weekly ranking (default 30)")
    parser.add_argument("--scout-sfw", type=int, default=20, metavar="N", help="Scout slot: all-ages (general) works — reserved quota, the SFW pool is thin (default 20)")
    parser.add_argument("--scout-monthly", type=int, default=25, metavar="N", help="Scout slot: works ranked high in DLsite monthly ranking (default 25)")
    parser.add_argument("--scout-fresh", type=int, default=10, metavar="N", help="Scout slot: highest downloads-per-day among recent releases (default 10). Deliberately NOT raised: asmr.one trails DLsite releases by ~2 months, so genuinely new works come from DLsite instead")
    parser.add_argument("--scout-classic", type=int, default=15, metavar="N", help="Scout slot: all-time cumulative downloads, for catalogue depth (default 15)")
    # 【既定値は scout 側の定数に従わせる / 2026-09-09】ここに 8 を直書きしていたため、
    # `main/scout.py` の `_POOL_PAGES` を 24 に上げても **CLI の既定値が上書きしていて効かなかった**
    # （実測: 定数だけ変えて実行しても「母集団 1600 件」のままだった）。
    parser.add_argument("--scout-pages", type=int, default=_SCOUT_POOL_PAGES, metavar="N",
                        help=f"Scout: pages of 200 recent releases to use as the candidate pool "
                             f"(default {_SCOUT_POOL_PAGES} = {_SCOUT_POOL_PAGES*200} works)")
    parser.add_argument("--scout-min-rating", type=float, default=4.5, metavar="X", help="Scout: minimum rate_average_2dp (default 4.5)")
    parser.add_argument("--scout-min-rate-count", type=int, default=30, metavar="N", help="Scout: minimum number of ratings, so unrated works are not picked (default 30)")
    parser.add_argument("--scout-include-free", action="store_true", help="Scout: include free (price 0) works. Default excludes them (download rankings are heavily biased toward free works)")
    parser.add_argument("--scout-include-trial", action="store_true", help="Scout: include trial/sample editions (無料版/体験版 etc). Default excludes them")
    parser.add_argument("--scout-include-foreign-title", action="store_true", help="Scout: include works whose audio is Japanese but whose title is written in Chinese (【中日文】/【日文版】 editions). Default excludes them")
    parser.add_argument("--scout-dry-run", action="store_true", help="Scout: print the selection without touching the queue")
    parser.add_argument("--scheduled", action="store_true", help="Unattended (cron) mode: acquire the shared heavy lock, cap works per run, pace between works, and safe-stop on repeated network failures")
    parser.add_argument("--max-works", type=int, default=3, metavar="N", help="Scheduled mode: max successful analyses per run (default 3, keeps the review/report queue from backing up)")
    parser.add_argument("--work-interval", type=float, default=5.0, metavar="SEC", help="Scheduled mode: seconds to wait between works (default 5.0)")
    parser.add_argument("--deadline-min", type=float, default=None, metavar="MIN", help="Scheduled mode: stop starting new works after MIN minutes. Per-work cost is driven by track count (measured 5.8-126 min), so a work count alone either wastes the window or overruns into the next heavy job")
    parser.add_argument("--max-consecutive-failures", type=int, default=3, metavar="N", help="Scheduled mode: safe-stop after N consecutive network failures (default 3)")
    parser.add_argument("--verbose", action="store_true", help="Enable verbose (DEBUG) logging")
    parser.add_argument("-v", "--version", action="version", version=f"%(prog)s {APP_VERSION}", help="Show version information and exit")
    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    if args.update:
        from main.updater import GitHubUpdater
        updater = GitHubUpdater()
        has_update, latest_ver, notes, zip_url = updater.check_for_updates()
        if has_update:
            console.print(f"[bold green]New update found: {latest_ver} (Current: {APP_VERSION})[/bold green]")
            preview_notes = notes[:300] + ('...' if len(notes) > 300 else '')
            console.print(f"[dim]{preview_notes}[/dim]\n")
            if Confirm.ask("Do you want to update now?"):
                updater.perform_self_update(zip_url)
        else:
            console.print(f"[green]You are running the latest version ({APP_VERSION}).[/green]")
        sys.exit(0)

    try:
        app = Mainframe()
        app.auto_all = args.all
        app.dry_run = args.dry_run
        app.scheduled = args.scheduled
        app.max_works = args.max_works
        app.work_interval = args.work_interval
        app.max_consecutive_failures = args.max_consecutive_failures
        app.deadline_min = args.deadline_min
        if args.scheduled:
            # --all を暗黙有効化（無人なので選択プロンプトを出さずファイル選択を自動化）
            app.auto_all = True

        if args.output:
            from pathlib import Path
            app.config.output_dir = Path(args.output)
            
        if args.proxy:
            app.config.proxy = args.proxy

        if args.no_playlist:
            app.config.create_playlist = False
            
        if getattr(app.config, 'dns', None) == "auto":
            fastest_dns = asyncio.run(NetworkDiagnostics.scan_best_dns(app.config.proxy))
            app.config.dns = fastest_dns or ""
            
        if args.search:
            app.search_online_works(args.search)
            sys.exit(0)

        if args.tag:
            formatted_tokens = [t if t.startswith("$") else f"$tagw:{t}$" for t in args.tag.split()]
            app.search_online_works(" ".join(formatted_tokens))
            sys.exit(0)

        if args.va:
            app.search_online_works(f"$va:{args.va}")
            sys.exit(0)

        if args.circle:
            app.search_online_works(f"$circle:{args.circle}")
            sys.exit(0)
        
        if args.list:
            if not args.rj_codes:
                console.print("[red]Please provide work codes to list (e.g., ./asmr --list RJ123456 or VJ123456)[/red]")
                sys.exit(1)
            
            async def list_rj(work_code):
                kernel = NetworkKernel(app.config)
                try:
                    meta_raw = await kernel.fetch(f"/api/workInfo/{work_code}")
                    track_lookup_id = get_track_lookup_id(meta_raw, work_code) if meta_raw else work_code
                    tracks_raw = await kernel.fetch(f"/api/tracks/{track_lookup_id}?v=2")
                    if not meta_raw or not tracks_raw:
                        console.print(f"[red]Failed to fetch info for {work_code}[/red]")
                        return
                    
                    orc = Orchestrator(kernel, app.config, app.db)
                    source_code = get_source_code(meta_raw, work_code)
                    
                    meta = WorkMetadata(
                        rj_id=source_code,
                        title=meta_raw.get('title', 'Unknown'),
                        circle=get_circle_name(meta_raw),
                        cv=[v['name'] for v in meta_raw.get('vas', [])],
                        tags=[get_localized_tag_name(t, getattr(app.config, 'tag_language_priority', None)) for t in meta_raw.get('tags', [])],
                        price=meta_raw.get('price', 0),
                        source_url=meta_raw.get('source_url', ''),
                        dl_count=meta_raw.get('dl_count', 0),
                        rating=meta_raw.get('rate_average_2dp', 0.0),
                        release_date=meta_raw.get('release_date', ''),
                        cover_url=meta_raw.get('mainCoverUrl', '')
                    )
                    root = orc.get_save_path(meta)
                    hierarchy = orc.parse_hierarchy(tracks_raw, root, root)
                    app.print_hierarchy(meta, hierarchy)
                finally:
                    await kernel.shutdown()
            
            for code in args.rj_codes:
                work_code = normalize_work_code(code)
                if work_code:
                    asyncio.run(list_rj(work_code))
            sys.exit(0)
            
        if args.test:
            console.print("\n[yellow]Pinging all API mirrors...[/yellow]")
            from rich.table import Table
            results = asyncio.run(NetworkDiagnostics.get_all_latencies(app.config.proxy, getattr(app.config, 'dns', None)))
            table = Table(show_header=True, header_style="bold blue")
            table.add_column("Mirror")
            table.add_column("Latency", justify="right")
            table.add_column("Status")
            table.add_column("Global (UptimeRobot)", justify="center")
            
            for mirror, latency, err, global_status in results:
                if latency != float('inf'):
                    ms = f"{latency*1000:.0f} ms"
                    status = "[green]Online[/green]"
                else:
                    ms = "Error"
                    status = f"[red]{err}[/red]"
                
                g_status = "-"
                if global_status:
                    if "UP" in global_status:
                        g_status = f"[green]{global_status}[/green]"
                    elif "DOWN" in global_status:
                        g_status = f"[red]{global_status}[/red]"
                    else:
                        g_status = global_status

                table.add_row(mirror, ms, status, g_status)
            console.print(table)
            sys.exit(0)
            
        if args.export:
            export_path = Path(args.export)
            ext = export_path.suffix.lower()
            if ext not in ['.csv', '.json']:
                console.print("[red]Export file must end with .csv or .json[/red]")
                sys.exit(1)
            
            if app.db.export_library(export_path):
                console.print(f"[green]Successfully exported library to {export_path}[/green]")
                sys.exit(0)
            else:
                console.print(f"[red]Failed to export library to {export_path}[/red]")
                sys.exit(1)
            
        # 無人(cron)モード: ネットワークに触れる前に環境検証と排他ロックを済ませる。
        # ロックの参照はプロセス終了まで保持する必要があるため app に持たせる。
        app._heavy_lock = None
        if args.scheduled:
            from main.analysis import run_preflight, acquire_heavy_lock
            report = run_preflight(require_persistence=True)
            report.log()
            if not report.ok:
                console.print("[bold red]事前チェックに失敗。処理を中止します。[/bold red]")
                sys.exit(1)
            app._heavy_lock = acquire_heavy_lock()
            if app._heavy_lock is None:
                console.print("[yellow]別の重い処理が実行中のためスキップします（次回に持ち越し）。[/yellow]")
                logging.info("Heavy lock busy; skipping this scheduled run.")
                sys.exit(0)
            logging.info("Heavy lock acquired; starting scheduled run.")

        if not args.resume and not args.rj_codes and not args.batch and not args.no_update_check:
            check_for_updates(app.config)

        if not args.resume:
            fastest_mirror = asyncio.run(NetworkDiagnostics.test_mirrors(app.config.proxy, getattr(app.config, 'dns', None)))
            if not fastest_mirror:
                console.print("\n[bold red][FATAL] All API mirrors are unreachable.[/bold red]")
                from rich.panel import Panel
                msg = (
                    "[bold yellow]ASMR.ONE is actively region-blocked outside of East Asia.[/bold yellow]\n\n"
                    "If you are outside Japan or China, you MUST use a VPN or proxy.\n"
                    "We highly recommend using [bold cyan]Cloudflare WARP[/bold cyan] to bypass this:\n\n"
                    "  1. Download WARP from [u cyan]https://one.one.one.one/[/u cyan]\n"
                    "  2. Open the app settings (gear icon)\n"
                    "  3. Select [bold white]Traffic and DNS (UDP)[/bold white] (not just DNS)\n"
                    "  4. Connect and run this downloader again.\n\n"
                    "[dim]Alternatively, configure a custom proxy in config.json.[/dim]"
                )
                console.print(Panel(msg, title="[bold red]Connection Blocked[/bold red]", border_style="red", expand=False))
                sys.exit(1)
            app.config.mirror = fastest_mirror
            app.config.save()
            time.sleep(1)

        if args.scout:
            from main.scout import run_scout
            kernel = NetworkKernel(app.config)

            async def _scout():
                try:
                    return await run_scout(
                        kernel, app.db,
                        rising=args.scout_rising,
                        sfw=args.scout_sfw,
                        monthly=args.scout_monthly,
                        fresh=args.scout_fresh,
                        classic=args.scout_classic,
                        pages=args.scout_pages,
                        require_paid=not args.scout_include_free,
                        exclude_trial=not args.scout_include_trial,
                        exclude_foreign_title=not args.scout_include_foreign_title,
                        min_rating=args.scout_min_rating,
                        min_rate_count=args.scout_min_rate_count,
                        dry_run=args.scout_dry_run,
                    )
                finally:
                    await kernel.shutdown()

            stats = asyncio.run(_scout())
            # 作品タイトルや枠内訳には [ ] が含まれ得る（【KU100】表記や区切り）。
            # rich にマークアップとして食われて消えるので escape してから出力する。
            from rich.markup import escape as _esc
            for p in stats["picked"]:
                console.print(
                    f"  [dim]{p['slot']:<8}[/dim] {p['release']} {p['code']:<12} "
                    f"¥{p['price']:<5} DL{p['dl']:<6} ★{p['rate']} "
                    f"{'[cyan]SFW[/cyan]' if p['sfw'] else '   '} {_esc(p['title'])}"
                )
            pend = len(app.db.queue_get_pending())
            slots = " / ".join(f"{k} {v}" for k, v in stats["by_slot"].items())
            console.print(
                f"[green]スカウト{'(dry-run)' if args.scout_dry_run else '完了'}[/green]: "
                f"母集団 {stats['pool']} 件 → 選定 {stats['selected']} 件 "
                f"({_esc(slots)}) / 新規キュー {stats['queued']} 件 "
                f"(ライブラリ済 {stats['skipped_in_library']} / 既にキュー {stats['already_queued']}) / "
                f"現在の pending {pend} 件"
            )
            sys.exit(0)

        if args.rj_codes or args.batch:
            codes = []
            if args.rj_codes:
                codes.extend(args.rj_codes)
            if args.batch:
                try:
                    with open(args.batch, 'r', encoding='utf-8') as f:
                        codes.extend([line.strip() for line in f if line.strip()])
                except Exception as e:
                    console.print(f"[red]Failed to read batch file: {e}[/red]")
                    sys.exit(1)
            
            added = 0
            for code in set(codes):
                work_code = normalize_work_code(code)
                if not work_code:
                    continue
                if app.db.get_work(work_code):
                    console.print(f"[yellow]Skipping {work_code}: Already in library.[/yellow]")
                    continue
                app.db.queue_add(work_code)
                added += 1
            
            if added > 0 or app.db.queue_get_pending():
                app.process_queue()
            else:
                console.print("[yellow]No valid or new work codes found to download.[/yellow]")
                
        elif args.resume:
            app.process_queue()
        else:
            app.menu_loop()
        
    except KeyboardInterrupt:
        console.print("\n\n[yellow]Interrupt received. Shutting down gracefully...[/yellow]")
        sys.exit(0)
    except Exception as e:
        from rich.panel import Panel
        msg = f"[bold red]An unexpected crash occurred:[/bold red]\n{e}\n\n[dim]Please check singularity.log for the full traceback.[/dim]"
        console.print(Panel(msg, title="[bold red]Application Crash[/bold red]", border_style="red", expand=False))
        logging.critical(f"Fatal error: {e}", exc_info=True)
        sys.exit(1)

if __name__ == "__main__":
    main()
