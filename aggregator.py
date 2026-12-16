import requests
import csv
import io
import os
from abc import ABC, abstractmethod
import logging
import warnings
import json
import sys
from datetime import datetime
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

# Configure logging
logging.basicConfig(level=logging.ERROR)
logger = logging.getLogger(__name__)


class Aggregator(ABC):
    """
    Abstract class for Aggregators

    Attributes
    ----------
    base_url : str
        Base URL for the API, either production or development
        "https://api.microbiomedata.org" or "https://api-dev.microbiomedata.org"
    nmdc_api_token : str
        API bearer token to access the API
    aggregation_filter : str
        Filter to apply to the aggregation collection endpoint to get applicable records (set in subclasses)
        Note the use of the ^ character to match the beginning of the string which optimizes the query
        e.g. '{"was_generated_by":{"$regex":"^nmdc:wfmp"}}'
    workflow_filter : str
        Filter to apply to the workflow collection endpoint to get applicable records (set in subclasses)
        e.g. '{"type":"nmdc:MetaproteomicsAnalysis"}'
    """


    def __init__(self):
        # if no env is passed in, default to dev
        if not os.getenv("ENV", None):
            self.base_url = "https://api-dev.microbiomedata.org"
        # if it is passed in, do some checks
        else:
            if os.getenv("ENV") not in ["dev", "prod"]:
                warnings.warn(f"Invalid ENV value: {os.getenv('ENV')}. Should be one of [dev, prod]. Defaulting to dev.")
                self.base_url = "https://api-dev.microbiomedata.org"
            if os.getenv("ENV") == "dev":
                self.base_url = "https://api-dev.microbiomedata.org"
            elif os.getenv("ENV") == "prod":
                self.base_url = "https://api.microbiomedata.org"
        
        self.get_bearer_token()
        # The following attributes are set in the subclasses
        self.aggregation_filter = ""
        self.workflow_filter = ""
    
    @staticmethod
    def add_to_dict(d, k, v):
        """Function to add a value to a dictionary key, summing the values if the key already exists

        Parameters
        ----------
        d : dict
            Dictionary to add the key and value to
        k : str
            Key to add to the dictionary
        v : int
            Value to add to the key in the dictionary

        Returns
        -------
        dict
            Dictionary with the key and value added
        """
        if k in d.keys():
            d[k] += v
        else:
            d[k] = v
        return d
    
    def get_bearer_token(self):
        """Function to get the bearer token from the API using the /token endpoint

        Parameters
        ----------
        None, but uses the NMDC_CLIENT_ID and NMDC_CLIENT_PW environment variables to get the token and set the nmdc_api_token attribute
        """
        token_request_body = {
            "grant_type": "client_credentials",
            "client_id": os.getenv("NMDC_CLIENT_ID"),
            "client_secret": os.getenv("NMDC_CLIENT_PW"),
        }

        rv = requests.post(self.base_url + "/token", data=token_request_body)
        token_response = rv.json()
        if "access_token" not in token_response:
            logger.error(
                f"Getting token failed: {token_response}, Status code: {rv.status_code}"
            )
            raise Exception(
                f"Getting token failed: {token_response}, Status code: {rv.status_code}"
            )
        self.nmdc_api_token = token_response["access_token"]

    def get_results(self, collection: str, filter="", max_page_size=100, fields="", return_all=True):
        """General function to get results from the API using the collection endpoint with optional filter and fields

        Parameters
        ----------
        collection : str
            Collection name to query, e.g. "functional_annotation_agg"
        filter : str, optional
            Filter to apply to the query written in JSON format for MongoDB
            e.g. '{"was_generated_by":{"$regex":"wfmp"}}'
            Default is an empty string, which does not apply a filter
        max_page_size : int, optional
            Maximum number of records to return in a single page
            Default is 100
        fields : str, optional
            Fields to return in the query, separated by commas without spaces if multiple
            e.g. "id,data_object_type,url"
            Default is an empty string, which returns all fields
        return_all : bool, optional
            If True, returns all pages of results. If False, returns only the first page.
            Default is True
        """

        # Get initial results (before next_page_token is given in the results)
        result_list = []
        og_url = f"{self.base_url}/nmdcschema/{collection}?&filter={filter}&max_page_size={max_page_size}&projection={fields}"
        resp = requests.get(og_url)
        initial_data = resp.json()
        results = initial_data.get("resources", [])
        i = 0

        if results == []:
            # if no results are returned
            return result_list

        # append first page of results to an empty list
        for result in results:
            result_list.append(result)

        # If return_all is False, return only the first page
        if not return_all:
            return result_list

        # if there are multiple pages of results returned
        if initial_data.get("next_page_token"):
            next_page_token = initial_data["next_page_token"]

            while True:
                i = i + max_page_size
                url = f"{self.base_url}/nmdcschema/{collection}?&filter={filter}&max_page_size={max_page_size}&page_token={next_page_token}&projection={fields}"
                response = requests.get(url)
                data_next = response.json()

                results = data_next.get("resources", [])
                result_list.extend(results)
                next_page_token = data_next.get("next_page_token")

                if not next_page_token:
                    break

        return result_list

    def get_previously_aggregated_workflow_ids(self):
        """Function to return all ids of workflow execution ids that have already been aggregated.

        Uses the aggregation_filter attribute to filter the results for subclasses.

        Returns
        -------
        list
            List of workflow ids that have already been aggregated
        """
        raise NotImplementedError("This method has known issues and should not be used.")
        agg_col = self.get_results(
            collection="functional_annotation_agg",
            filter=self.aggregation_filter,
            max_page_size=10000,
            fields="was_generated_by",
        )
        ids = list(set([x["was_generated_by"] for x in agg_col]))
        return ids

    def check_for_aggregation_records(self, workflow_id: str):
        """Function to check if aggregation records exist for a specific workflow ID.

        Parameters
        ----------
        workflow_id : str
            The workflow ID to check for existing aggregation records

        Returns
        -------
        bool
            True if records exist for this workflow ID, False otherwise
        """
        filter_str = f'{{"was_generated_by":"{workflow_id}"}}'
        
        # No need to return all records, just check if any exist
        agg_col = self.get_results(
            collection="functional_annotation_agg",
            filter=filter_str,
            max_page_size=100,
            fields="was_generated_by",
            return_all=False
        )
        return len(agg_col) > 0

    def get_workflow_records(self):
        """Function to return full workflow execution records in the database

        Returns
        -------
        list of dict
            List of workflow execution records, each represented as a dictionary
        """
        act_col = self.get_results(
            collection="workflow_execution_set",
            filter=self.workflow_filter,
            max_page_size=500,
            fields="",
        )
        return act_col

    @staticmethod
    def get_path_to_failed_batches_file(fallback_dir: str = "/tmp") -> str:
        """Return the path to the file into which we can write failed submission batches.

        If the `LOG_FILE` environment variable contains a path to a file, we'll use its parent
        directory as the parent directory of the failed batches file. Otherwise, we'll use the
        directory whose path was passed in as the parent directory of the failed batches file.

        You can run the following doctests via: $ uv run python -m doctest -v aggregator.py

        Environment variable empty:
        >>> orig_log_file = os.environ.pop("LOG_FILE", None)
        >>> Aggregator.get_path_to_failed_batches_file()
        '/tmp/failed_submission_batches.txt'
        >>> Aggregator.get_path_to_failed_batches_file(fallback_dir="/potato")
        '/potato/failed_submission_batches.txt'

        Environment variable empty-ish:
        >>> os.environ["LOG_FILE"] = "   "
        >>> Aggregator.get_path_to_failed_batches_file()
        '/tmp/failed_submission_batches.txt'

        Environment variable normal:
        >>> os.environ["LOG_FILE"] = "/foo/bar/agg.log"
        >>> Aggregator.get_path_to_failed_batches_file()
        '/foo/bar/failed_submission_batches.txt'

        Environment variable bare file:
        >>> os.environ["LOG_FILE"] = "agg.log"
        >>> Aggregator.get_path_to_failed_batches_file()
        'failed_submission_batches.txt'

        Restore environment variable to its initial state.
        >>> if orig_log_file is None:
        ...     _ = os.environ.pop("LOG_FILE", None)
        ... else:
        ...     os.environ["LOG_FILE"] = orig_log_file
        """

        # If the `LOG_FILE` environment variable contains a path to a file, use its parent directory
        # as the parent directory of the failed batches file. Otherwise, use the fallback.
        path_to_dir = fallback_dir
        path_to_log_file = os.getenv("LOG_FILE")
        if isinstance(path_to_log_file, str) and len(path_to_log_file.strip()) > 0:
            path_to_dir = os.path.dirname(path_to_log_file.strip())
        path_to_file = os.path.join(path_to_dir, "failed_submission_batches.txt")

        return path_to_file

    def submit_json_records(self, json_records, size_limit:int=25):
        """Function to submit records to the database using the post /metadata/json:submit endpoint

        Parameters
        ----------
        json_records : list
            List of dictionaries where each dictionary represents a record to be submitted to the database
        size_limit : int
            Maximum size limit for the submission in MB. Default is 25 MB.

        Returns
        -------
        int
            HTTP status code of the response
        """
        # Check size of submission, split if needed.
        def batch_records(records, max_size_mb=size_limit):
            record_size = sys.getsizeof(records) / (1024 * 1024)  # size in MB
            # if the size is within the limit, submit as is.
            if record_size <= max_size_mb:
                return [records]
            # split in half and see if the first half is within the size limit
            mid = len(records) // 2
            if sys.getsizeof(records[:mid]) / (1024 * 1024) <= max_size_mb:
                return [records[:mid]] + batch_records(records[mid:], max_size_mb)
            # if the first half is too large, recursively batch both halves
            return batch_records(records[:mid], max_size_mb) + batch_records(records[mid:], max_size_mb)

        record_batch = batch_records(json_records)
        url = f"{self.base_url}/metadata/json:submit"
        headers = {
            "accept": "application/json",
            "Authorization": f"Bearer {self.nmdc_api_token}",
            "Content-Type": "application/json",
        }

        # Get the path to the file into which we'll write the failed batches.
        path_to_failed_batches_file = self.get_path_to_failed_batches_file()

        for batch in record_batch:
            response = requests.post(url, headers=headers, json=batch)
            if response.status_code != 200:
                logger.error(f"Error submitting batch: {response.status_code}, {response.text}")
                logger.error(f"Saving failed batch to `{path_to_failed_batches_file}`: {batch}")
                try:
                    with open(path_to_failed_batches_file, "a") as f:
                        f.write(f"Called from subclass: {self.__class__.__name__}\n")
                        f.write(f"{datetime.now().isoformat()} - {json.dumps(batch)}\n")
                except OSError as ex:
                    logger.error(f"Failed to write failed batch to `{path_to_failed_batches_file}`: {ex}")

        return response.status_code

    def read_url_tsv(self, url):
        """Function to read a TSV file's content from a URL and convert it to a list of dictionaries

        Parameters
        ----------
        url : str
            URL to the TSV file

        Returns
        -------
        list
            List of dictionaries where each dictionary represents a row in the TSV file
        """
        # Increase the CSV field size limit to handle large fields
        csv.field_size_limit(sys.maxsize)
        
        response = requests.get(url)

        # Read the TSV content
        tsv_content = response.content.decode("utf-8")

        # Use csv.reader to parse the TSV content
        tsv_reader = csv.reader(io.StringIO(tsv_content), delimiter="\t")

        # Convert the TSV content to a list of dictionaries
        tsv_data = []
        headers = next(tsv_reader)  # Get the headers from the first row
        for row in tsv_reader:
            tsv_data.append(dict(zip(headers, row)))

        return tsv_data

    def sweep(self):
        """This is the main action function for the Aggregator class.

        It performs the following steps:
        1. Get list of workflow IDs that have already been added to the functional_annotation_agg collection
        2. Get list of all applicable workflow in the database, as defined by the workflow_filter attribute
        3. For each workflow that is not in the list of previously aggregated records:
            a. Process the activity according to the process_activity method in the subclass
            b. Prepare a json record for the database with the annotations and counts
            c. Submit json to the database using the post /metadata/json endpoint

        Returns
        -------
        None
        """
        # Get list of all workflow records
        mp_wf_recs = self.get_workflow_records()

        # Iterate through all of the workflow records
        for mp_wf_rec in mp_wf_recs:

            # If the workflow has already been aggregated, skip it
            if self.check_for_aggregation_records(mp_wf_rec["id"]):
                continue
            try:
                functional_agg_dict = self.process_activity(mp_wf_rec)
            except Exception as ex:
                # Log the error and continue to the next record
                logger.error(f"Error processing activity {mp_wf_rec['id']}: {ex}")
                continue

            # Prepare a  json record for the database
            json_records = []
            for k, v in functional_agg_dict.items():
                json_records.append(
                    {
                        "was_generated_by": mp_wf_rec["id"],
                        "gene_function_id": k,
                        "count": v,
                        "type": "nmdc:FunctionalAnnotationAggMember",
                    }
                )
            json_record_full = {"functional_annotation_agg": json_records}

            response = self.submit_json_records(json_record_full)
            if response != 200:
                logger.error(
                    f"Error submitting the aggregation records for the workflow: {mp_wf_rec['id']}, Response code: {response}"
                )
            if response == 200:
                logger.info(f"Successfully submitted aggregation records for workflow: {mp_wf_rec['id']}")

    def sweep_success(self):
        """Function to check the results of the sweep and ensure that the records were added to the database

        Returns
        -------
        bool
            True if all records were added to the functional_annotation_agg collection, False otherwise
        """
        # Get list of workflow IDs that have already been processed
        mp_wf_in_agg = self.get_previously_aggregated_workflow_ids()

        # Get list of all workflow records
        mp_wf_recs = self.get_workflow_records()

        # If there are any records that were not processed, return FALSE
        check = [x["id"] in mp_wf_in_agg for x in mp_wf_recs]
        if all(check):
            return True
        else:
            return False

    @abstractmethod
    def process_activity(self, act):
        """
        Abstract method to process an activity record.  This method must be implemented in the subclass.

        Parameters
        ----------
        act : dict
            Activity record to process

        Returns
        -------
        dict
            Dictionary of functional annotations with their respective counts
        """
        pass
