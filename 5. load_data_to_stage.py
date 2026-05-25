# import os
# import sys
# import logging
# from pathlib import Path
# from snowflake.snowpark import Session

# # initiate logging
# logging.basicConfig(stream=sys.stdout, level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s', datefmt='%I:%M:%S')

# def get_snowpark_session() -> Session:
#     connection_parameters = {
#         "ACCOUNT": "LREFNEH-BK41347",
#         "USER": "snowpark_user",
#         "PASSWORD": "Test@12$4",
#         "ROLE": "SYSADMIN",
#         "DATABASE": "sales_dwh",
#         "SCHEMA": "source"
#     }
#     return Session.builder.configs(connection_parameters).create()

# def traverse_directory(directory_path, extension):
#     local_files = []
#     partitions = []
#     base_path = Path(directory_path)
    
#     # Check if directory exists
#     if not base_path.exists():
#         print(f"CRITICAL: Folder not found at {directory_path}")
#         return [], []

#     for file in base_path.rglob(f"*{extension}"):
#         local_files.append(str(file))
#         relative_path = file.parent.relative_to(base_path)
#         partitions.append(str(relative_path).replace('\\', '/'))
        
#     return local_files, partitions

# def main():
#     print(">>> Connecting to Snowflake...")
#     session = get_snowpark_session()
    
#     directory_path = r'C:\Users\forkm\Downloads\3-region-sales-data\sales'
#     stage_location = '@sales_dwh.source.my_internal_stg'

#     try:
#         for ext in ['.csv', '.parquet', '.json']:
#             files, partitions = traverse_directory(directory_path, ext)
            
#             print(f"DEBUG: Found {len(files)} files for extension {ext}")
            
            
#             for i in range(len(files)):
#                 prefix = "/" if partitions[i] and not partitions[i].startswith("/") else ""
#                 target_path = f"{stage_location}{prefix}{partitions[i]}"
                
#                 print(f"UPLOADING: {Path(files[i]).name} -> {target_path}")
                
#                 session.file.put(
#                     files[i],
#                     target_path,
#                     auto_compress=False,
#                     overwrite=True,
#                     parallel=10
#                 )
        
#         print("--- DEPLOYMENT FINISHED ---")

#     except Exception as e:
#         print(f"CRITICAL ERROR: {e}")
#     finally:
#         session.close()

# # --- THIS PART IS MANDATORY ---
# if __name__ == "__main__":
#     main()


























import os
import sys
import logging
from pathlib import Path
from snowflake.snowpark import Session

# initiate logging
logging.basicConfig(stream=sys.stdout, level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s', datefmt='%I:%M:%S')

def get_snowpark_session() -> Session:
    connection_parameters = {
        "ACCOUNT": "LREFNEH-BK41347",
        "USER": "snowpark_user",
        "PASSWORD": "Test@12$4",
        "ROLE": "SYSADMIN",
        "DATABASE": "cortex_sales_dwh",
        "SCHEMA": "source"
    }
    return Session.builder.configs(connection_parameters).create()

def traverse_directory(directory_path, extension):
    local_files = []
    partitions = []
    base_path = Path(directory_path)

    if not base_path.exists():
        print(f"CRITICAL: Folder not found at {directory_path}")
        return [], []

    for file in base_path.rglob(f"*{extension}"):
        local_files.append(str(file))
        # This calculates the folder structure starting FROM 3-region-sales-data
        relative_path = file.parent.relative_to(base_path)
        partitions.append(str(relative_path).replace('\\', '/'))
        
    return local_files, partitions

def main():
    print(">>> Connecting to Snowflake...")
    session = get_snowpark_session()
    
    # Updated directory path (Note: removed trailing backslash to avoid string escape issues)
    directory_path = r'C:\Users\forkm\Downloads\3-region-sales-data'
    stage_location = '@cortex_sales_dwh.source.internal_stg'

    try:
        for ext in ['.csv', '.parquet', '.json']:
            files, partitions = traverse_directory(directory_path, ext)
            
            print(f"\nDEBUG: Found {len(files)} files for extension {ext}")
            
            for i in range(len(files)):
                # Ensure the path starts with / and ends with / for Snowflake directories
                clean_part = partitions[i]
                if clean_part and not clean_part.startswith("/"):
                    clean_part = "/" + clean_part
                if clean_part and not clean_part.endswith("/"):
                    clean_part = clean_part + "/"
                
                target_path = f"{stage_location}{clean_part}"
                
                print(f"UPLOADING: {Path(files[i]).name} -> {target_path}")
                
                # Execute PUT and capture result
                put_result = session.file.put(
                    files[i],
                    target_path,
                    auto_compress=False,
                    overwrite=True,
                    parallel=10
                )
                
                # Snowpark put_result is a list of Rows. Status is at index 4.
                print(f"   STATUS: {put_result[0][4]}")
        
        print("\n--- DEPLOYMENT FINISHED ---")

    except Exception as e:
        print(f"CRITICAL ERROR: {e}")
    finally:
        session.close()

if __name__ == "__main__":
    main()