import sys
import os
import ftplib
import json
import time
import requests
from postmarker.core import PostmarkClient
from src.documents.xml_parsing import read_xml_content, parse_xml_content
from src.global_vars import data_dir, fastapi_port
from src.indexing.build_synonym_tables import build_synonym_tables
from src.indexing.index import _pmid_to_table_name

port = fastapi_port
km_url = 'http://localhost:' + str(port) + '/api/kinderminer'
hyp_eval_url = 'http://localhost:' + str(port) + '/api/hypothesis_eval'
indexing_url = 'http://localhost:' + str(port) + '/api/index'
doc_url = 'http://localhost:' + str(port) + '/api/documents'
icite_folder = os.path.join(data_dir, '_icite')
xml_folder = os.path.join(data_dir, '_xml')

def populate_db():
    start_time = time.perf_counter()

    # figure out what to download
    max_files = sys.maxsize
    response = requests.get(doc_url + "/origins").json()
    already_downloaded = response['result']
    files_to_download = _get_files_to_download(already_downloaded, max_files)
    print(f"N Files to download: {len(files_to_download)}")

    # add docs
    os.makedirs(xml_folder, exist_ok=True)
    changed_tables = set()  # document tables that get new or revised documents, for abbreviation mining
    for file in files_to_download:
        ftp_dir = file[0]
        remote_filename = file[1]
        xml_content = _download_xml(ftp_dir, remote_filename, xml_folder)
        docs = parse_xml_content(xml_content, remote_filename)
        for doc in docs:
            doc.citation_count = None
        payload = {"documents": [doc.to_dict() for doc in docs]}
        changed_tables.update(_pmid_to_table_name(doc.pmid) for doc in docs)

        response = requests.post(doc_url, json=payload).json()
        print(f"Added {len(payload['documents']):,} documents from {remote_filename}")

        # delete the local .xml.gz file to save space
        local_filename = os.path.join(xml_folder, remote_filename)
        if os.path.exists(local_filename):
            os.remove(local_filename)

    # add icite citation count data if available
    # icite data can be downloaded from: https://nih.figshare.com/collections/iCite_Database_Snapshots_NIH_Open_Citation_Collection_/4586573
    # scroll down and then download the .tar.gz and extract the .json files.
    if os.path.exists(icite_folder):
        icite_jsons = [f for f in os.listdir(icite_folder) if f.endswith('.json')]
        print(f"Found {len(icite_jsons)} iCite JSON files to process.")
        for icite_json in icite_jsons:
            print(f"Processing {icite_json}...")
            json_path = os.path.join(icite_folder, icite_json)
            payload = {"documents": []}
            with open(json_path, 'r') as f:
                for line in f:
                    try:
                        _json = json.loads(line)
                        pmid = _json['pmid']
                        citation_count = _json.get('citation_count', 0)
                        payload_item = {"pmid": pmid, "citation_count": citation_count}
                        payload["documents"].append(payload_item)
                    except json.JSONDecodeError:
                        print(f"Error decoding JSON from line in {icite_json}: {line}")

            print(f"Adding citation count data for {len(payload['documents']):,} documents from {icite_json}")
            response = requests.post(doc_url, json=payload).json()
            
            # rename .json file to .json.old to avoid reprocessing
            if response.get('status', '') == 'finished':
                old_json_path = os.path.join(icite_folder, icite_json + '.old')
                if os.path.exists(old_json_path):
                    os.remove(old_json_path)
                os.rename(json_path, old_json_path)
                print(f"Successfully added citation count data from {icite_json}. API response: {response}")
            else:
                raise ValueError(f"Failed to add citation count data from {icite_json}, API response: {response}")
    else:
        print("No _icite folder found, skipping adding citation count data.")
    
    # index docs
    response = requests.post(indexing_url, json={}).json()
    job_id = response['id']
    while True:
        response = requests.get(indexing_url + f"?id={job_id}").json()
        print("Indexing status: ", response)
        if response['status'] in ['finished', 'failed']:
            break
        time.sleep(60)

    # refresh the synonym tables /api/expand uses: a new MeSH year if NLM has released one, and
    # abbreviations mined from the documents just added. a failure here doesn't affect the index,
    # so it's reported in the email rather than raised
    synonym_summary = "Synonym tables: not refreshed (indexing didn't finish)"
    if response['status'] == 'finished':
        try:
            synonym_summary = build_synonym_tables(data_dir, changed_tables=sorted(changed_tables))
        except Exception as e:
            synonym_summary = f"Synonym tables: refresh failed: {e}"
        print(synonym_summary)

    elapsed_time = time.perf_counter() - start_time

    # send email to notify admins of index update status
    email_sender = os.getenv('EMAIL_SENDER_ADDRESS', "")
    email_sendto = os.getenv('EMAIL_SENDTO_ADDRESS', "")
    email_token = os.getenv('EMAIL_TOKEN', "")
    email_subj_prepend = os.getenv('EMAIL_SUBJECT_PREPEND', "")
    email_subject = f"{email_subj_prepend}indexing {response.get('status', '(unknown status)')}"
    email_body = f"Elapsed time: {(elapsed_time / 3600):.2f} hours<br>" + \
        f"XML files: {len(files_to_download)}<br>" + \
        synonym_summary

    for email in [e for e in email_sendto.split(",") if e]:
        _send_email(email_sender, email, email_subject, email_body, email_token)

def _connect_to_ftp_server(ftp_dir: str, ftp_address: str = 'ftp.ncbi.nlm.nih.gov') -> ftplib.FTP:
    """Connect to the FTP server and return the FTP object."""
    ftp = ftplib.FTP(ftp_address)
    ftp.login()
    ftp.cwd(ftp_dir)
    return ftp

def _get_remote_filenames(ftp_dir: str) -> list[str]:
    """Get the list of .xml.gz filenames from the FTP server."""
    ftp = _connect_to_ftp_server(ftp_dir)
    remote_filenames = ftp.nlst()
    ftp.quit()

    # return only .xml.gz files
    return [filename for filename in remote_filenames if filename.endswith('.xml.gz')]

def _get_files_to_download(already_downloaded: list[str], max_files = sys.maxsize) -> list[str]:
    if len(already_downloaded) >= max_files:
        print("Already downloaded max number of files.")
        return []

    baseline = _get_remote_filenames('pubmed/baseline')
    update = _get_remote_filenames('pubmed/updatefiles')
    baseline_to_download = list(set(baseline) - set(already_downloaded))
    update_to_download = list(set(update) - set(already_downloaded))
    baseline_to_download.sort()
    update_to_download.sort()

    max_additional_files = max_files - len(already_downloaded)
    if len(baseline_to_download) + len(update_to_download) > max_additional_files:
        if len(baseline_to_download) >= max_additional_files:
            baseline_to_download = baseline_to_download[:max_additional_files]
            update_to_download = []
        else:
            n_remaining = max_additional_files - len(baseline_to_download)
            update_to_download = update_to_download[:n_remaining]

    return [('pubmed/baseline', f) for f in baseline_to_download] + [('pubmed/updatefiles', f) for f in update_to_download]

def _download_xml(ftp_dir: str, remote_filename: str, xml_dir: str, retries: int = 0) -> str:
    """Download the .xml.gz file from the FTP server and return its content."""
    local_filename = os.path.join(xml_dir, remote_filename)

    # download the file if not already present
    if not os.path.exists(local_filename):
        ftp = _connect_to_ftp_server(ftp_dir)
        with open(local_filename, 'wb') as f:
            ftp.retrbinary("RETR " + remote_filename, f.write)
        ftp.quit()

    # read content
    try:
        xml_content = read_xml_content(local_filename)
    except Exception as e:
        print(f"Error reading XML content from {local_filename}: {e}")

        if retries >= 3:
            raise ValueError(f"Failed to download and read {remote_filename} after {retries} retries.")

        # delete the potentially corrupted file
        if os.path.exists(local_filename):
            os.remove(local_filename)
        
        # call the function recursively to attempt redownloading and reading again
        return _download_xml(ftp_dir, remote_filename, xml_dir, retries + 1)
    
    return xml_content

def _send_email(from_addr: str, user_email: str, subject: str, body: str, api_token: str) -> None:
    # If no token (or empty), just skip sending
    if not api_token:
        print("WARNING: No email API token provided, skipping email notification.")
        return
    if not from_addr or not user_email:
        print("WARNING: No from/to email address provided, skipping email notification.")
        return

    try:
        client = PostmarkClient(server_token=api_token.strip())
        client.emails.send(
            From=from_addr.strip(),
            To=user_email.strip(),
            Subject=subject,
            HtmlBody=body
        )
        print("Email sent successfully.")
    except Exception as ex:
        # swallow all email errors (invalid token, network, etc.)
        print("WARNING: Error sending email notification: " + str(ex))

    # sleep 1 sec to avoid rate limiting if we're sending multiple emails
    time.sleep(1)

if __name__ == '__main__':
    populate_db()
