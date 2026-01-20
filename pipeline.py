import pandas as pd
import json
import glob
import os

def load_data():
    """Simulates reading from different sources"""
    print("Loading data...")
    
    # 1. Streaming Events (JSON Lines)
    events_df = pd.read_json('data/events.json', lines=True)
    
    # 2. Batch Transactions (CSV)
    transactions_df = pd.read_csv('data/transactions.csv')
    
    # 3. Users DB (CSV simulating SQL table)
    users_df = pd.read_csv('data/users_db.csv')
    
    return events_df, transactions_df, users_df

def process_data(events_df, transactions_df, users_df):
    """
    Core Logic: Clean, Join, and Aggregate.
    Goal: Create 'user_session_analysis' table.
    """
    print("Processing data...")

    # --- Step 1: Prepare Transactions ---
    # Convert timestamp
    transactions_df['transaction_timestamp'] = pd.to_datetime(transactions_df['transaction_timestamp'])
    
    # --- Step 2: Prepare Users ---
    # Simple cleanup if needed
    
    # --- Step 3: Prepare Events ---
    # Convert timestamp
    events_df['event_timestamp'] = pd.to_datetime(events_df['event_timestamp'])
    
    # Nest events by session_id to simulate BigQuery REPEATED RECORD
    # We want a list of event details for each session
    # First, convert event row to a dictionary struct
    events_df['event_struct'] = events_df.apply(lambda x: {
        'event_id': x['event_id'],
        'type': x['event_type'],
        'timestamp': x['event_timestamp'].isoformat(),
        'details': x['event_details']
    }, axis=1)
    
    # Group events by session
    events_grouped = events_df.groupby('session_id')['event_struct'].apply(list).reset_index()
    events_grouped.rename(columns={'event_struct': 'events'}, inplace=True)
    
    # Get session start time (min event time)
    session_start = events_df.groupby('session_id')['event_timestamp'].min().reset_index()
    session_start.rename(columns={'event_timestamp': 'session_start_time'}, inplace=True)
    
    # Merge grouped events with start time
    sessions_enriched = pd.merge(events_grouped, session_start, on='session_id')

    # --- Step 4: Unified Join ---
    # Requirement: "por cada sesión que resultó en una transacción" -> Inner Join with Transactions
    
    # Join Transactions with enriched Sessions
    fact_table = pd.merge(transactions_df, sessions_enriched, on='session_id', how='inner')
    
    # Join with Users
    final_table = pd.merge(fact_table, users_df, on='user_id', how='left')
    
    return final_table

def save_output(df):
    """Simulates loading to BigQuery (saving as JSON lines for visibility)"""
    if not os.path.exists('output'):
        os.makedirs('output')
        
    output_path = 'output/user_session_analysis.json'
    
    # Convert timestamps to string for JSON serialization
    df['transaction_timestamp'] = df['transaction_timestamp'].astype(str)
    df['session_start_time'] = df['session_start_time'].astype(str)
    
    df.to_json(output_path, orient='records', lines=True, indent=2)
    print(f"Pipeline finished. Data saved to {output_path}")
    print("\nSample Output Record:")
    print(df.head(1).to_dict(orient='records'))

if __name__ == "__main__":
    try:
        events, transactions, users = load_data()
        result_df = process_data(events, transactions, users)
        save_output(result_df)
    except Exception as e:
        print(f"Pipeline failed: {e}")
