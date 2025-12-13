import sys
import os
import json
import argparse

# Add src directory to Python path to find analytics_core module
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'src'))

from analytics_core.configuration_manager import load_configuration
from analytics_core.data_loader import load_dataset, compute_derived_columns
from analytics_core.data_processor import DataProcessor
from analytics_core.logging_setup import initialize_logging
from analytics_core.data_validator import DataValidator
from rich.console import Console
from rich.table import Table
from rich.panel import Panel
from rich.progress import Progress, SpinnerColumn, TextColumn
from rich import box
from rich.text import Text

def format_result_as_table(console, result, operation_name, operation_type):
    if operation_type == "aggregation":
        table = Table(title=f"{operation_name}", box=box.ROUNDED, show_header=True, header_style="bold magenta")
        table.add_column("Metric", style="cyan", no_wrap=True)
        table.add_column("Value", style="green", justify="right")
        
        for key, value in result.items():
            if isinstance(value, (int, float)):
                formatted_value = f"{value:,.2f}" if isinstance(value, float) else f"{value:,}"
            else:
                formatted_value = str(value)
            table.add_row(key, formatted_value)
        
        console.print(table)
    
    elif operation_type == "groupby":
        if not result:
            console.print(f"[yellow]No results for {operation_name}[/yellow]")
            return
        
        table = Table(title=f"{operation_name}", box=box.ROUNDED, show_header=True, header_style="bold magenta")
        
        keys = list(result[0].keys())
        for key in keys:
            justify = "right" if any(k in key for k in ["sum", "avg", "count", "min", "max", "Amount", "Quantity", "Age"]) else "left"
            table.add_column(key, style="cyan" if "_" not in key else "green", justify=justify)
        
        for row in result[:20]:
            formatted_row = []
            for key in keys:
                value = row[key]
                if isinstance(value, (int, float)):
                    formatted_value = f"{value:,.2f}" if isinstance(value, float) else f"{value:,}"
                else:
                    formatted_value = str(value)
                formatted_row.append(formatted_value)
            table.add_row(*formatted_row)
        
        if len(result) > 20:
            console.print(table)
            console.print(f"[dim]... and {len(result) - 20} more rows[/dim]\n")
        else:
            console.print(table)

def main():
    console = Console()
    
    try:
        initialize_logging()
        
        parser = argparse.ArgumentParser(
            description='CSV Analytics Processing System',
            formatter_class=argparse.RawDescriptionHelpFormatter,
            epilog="""
Example:
  python3 run_local.py --config myconfig.json
            """
        )
        parser.add_argument(
            '--config', 
            default='transactions_analysis_config.json',
            help='Path to configuration file (default: transactions_analysis_config.json)'
        )
        args = parser.parse_args()
        
        console.print(Panel.fit(
            "[bold cyan]CSV Analytics Processing System[/bold cyan]",
            border_style="blue"
        ))
        
        try:
            cfg = load_configuration(args.config)
            console.print(f"[green]SUCCESS:[/green] Config loaded: [cyan]{args.config}[/cyan]")
        except FileNotFoundError:
            console.print(f"[red]ERROR:[/red] Config file '{args.config}' not found!")
            sys.exit(1)
        except json.JSONDecodeError as e:
            console.print(f"[red]ERROR:[/red] Invalid JSON in '{args.config}': {e}")
            sys.exit(1)

        try:
            df = load_dataset(cfg["input_csv"])
            console.print(f"[green]SUCCESS:[/green] Dataset loaded: [cyan]{cfg['input_csv']}[/cyan] ({len(df):,} rows)")
        except FileNotFoundError:
            console.print(f"[red]ERROR:[/red] CSV file '{cfg['input_csv']}' not found!")
            sys.exit(1)
        except Exception as e:
            console.print(f"[red]ERROR:[/red] Failed to load CSV: {e}")
            sys.exit(1)
        
        validation_config = cfg.get("data_quality", None)
        if validation_config:
            console.print("\n[bold yellow]Running data quality checks...[/bold yellow]")
            validator = DataValidator(validation_config)
            df, quality_report = validator.validate_and_clean(df)
            
            print(quality_report.summary())
            
            if quality_report.has_errors():
                console.print("[red]ERROR:[/red] Data quality validation failed. Cannot proceed.")
                sys.exit(1)
            
            if quality_report.has_warnings():
                console.print("[yellow]WARNING:[/yellow] Data quality issues detected but continuing...")
        
        derived = cfg.get("derived_fields", {})
        if derived:
            df = compute_derived_columns(df, derived)
            console.print(f"[green]SUCCESS:[/green] Derived fields computed: {len(derived)} fields")

        info_table = Table(box=box.SIMPLE, show_header=False, padding=(0, 2))
        info_table.add_row("[bold]Rows:[/bold]", f"{len(df):,}")
        info_table.add_row("[bold]Columns:[/bold]", f"{len(df.columns)}")
        info_table.add_row("[bold]Operations:[/bold]", f"{len(cfg['operations'])}")
        info_table.add_row("[bold]Memory:[/bold]", f"{df.memory_usage(deep=True).sum() / 1024:.2f} KB")
        
        console.print("\n")
        console.print(Panel(info_table, title="[bold]Dataset Summary[/bold]", border_style="green"))

        engine = DataProcessor()
        results = {}

        console.print(f"\n[bold cyan]Running {len(cfg['operations'])} operations...[/bold cyan]\n")
        
        for i, op in enumerate(cfg["operations"], 1):
            console.print(f"[bold blue]Operation {i}/{len(cfg['operations'])}:[/bold blue] [yellow]{op['name']}[/yellow] [dim]({op['type']})[/dim]")
            
            res = engine.run_operation(df, op)
            results[op["name"]] = res
            
            format_result_as_table(console, res, op['name'], op['type'])
            console.print()

        console.print(Panel.fit(
            "[bold green]SUCCESS: All operations completed successfully[/bold green]",
            border_style="green"
        ))
            
    except KeyboardInterrupt:
        console.print("\n[yellow]WARNING: Process interrupted by user. Exiting...[/yellow]")
        sys.exit(130)
        
    except Exception as e:
        console.print(f"\n[red]ERROR: {e}[/red]")
        sys.exit(1)

if __name__ == "__main__":
    main()
