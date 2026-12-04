#!/usr/bin/env python
"""
pb_process_tools - Utilities used within the PB Process Tools system.
"""
# This file is part of 'pb_process_tools'
# A set of utilities for batch processing data.
#
# Copyright 2018 Pete Bunting
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
#
# Purpose:  Utilities used within the PB Process Tools System.
#
# Author: Pete Bunting
# Email: pfb@aber.ac.uk
# Date: 12/11/2018
# Version: 4.2.1

import collections.abc
import datetime
import glob
import gzip
import json
import logging
import os
import string
import time
import uuid

logger = logging.getLogger(__name__)


def _lock_file_path(input_file: str) -> str:
    file_path, file_name = os.path.split(input_file)
    return os.path.join(file_path, f".{file_name}.lok")


def _try_acquire_lock_once(lock_file_path: str) -> bool:
    try:
        lock_fd = os.open(
            lock_file_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644
        )
    except FileExistsError:
        return False
    with os.fdopen(lock_fd, "w", encoding="utf-8") as fobj:
        fobj.write(f"{datetime.datetime.now().isoformat()}\n")
        fobj.flush()
    return True


def _is_number(val) -> bool:
    if isinstance(val, bool):
        return False
    try:
        float(val)
    except (ValueError, TypeError):
        try:
            complex(val)
        except (ValueError, TypeError):
            return False
    return True


class PBPTUtils:
    """General file locking, text/JSON I/O, and string utilities."""

    # pylint: disable=invalid-name

    @staticmethod
    def _delete_lock_file(lock_file_path: str) -> None:
        if os.path.exists(lock_file_path) and os.path.isfile(lock_file_path):
            os.remove(lock_file_path)

    def get_file_lock(
        self, input_file, sleep_period=1, wait_iters=120, use_except=False, timeout=3600
    ):
        """
        Acquire a hidden ``.<filename>.lok`` lock file alongside ``input_file``.

        If the lock cannot be acquired within ``wait_iters``, stale locks older than
        ``timeout`` seconds are cleaned up and acquisition is retried once.

        :param input_file: The input file for which the lock will be created.
        :param sleep_period: Time in seconds to sleep between retries (Default=1).
        :param wait_iters: Number of retry iterations before giving up (Default=120).
        :param use_except: If True, raise an exception if the lock cannot be gained.
        :param timeout: Lock expiry threshold in seconds (Default=3600).
        :return: True if the lock was acquired, False otherwise.
        """
        lock_file_path = _lock_file_path(input_file)
        got_lock = False
        for attempt in range(wait_iters + 1):
            if _try_acquire_lock_once(lock_file_path):
                got_lock = True
                break
            if attempt < wait_iters:
                time.sleep(sleep_period)

        if not got_lock:
            file_path, _ = os.path.split(input_file)
            self.clean_file_locks(file_path or ".", timeout)
            got_lock = _try_acquire_lock_once(lock_file_path)
            if not got_lock and use_except:
                raise TimeoutError(
                    f"Lock could not be gained for file: {input_file}"
                )
        return got_lock

    def release_file_lock(self, input_file, timeout=3600):
        """
        Release the lock file for ``input_file``.

        If removing the lock file fails, ``clean_file_locks`` is called as a fallback.

        :param input_file: The input file whose lock file will be released.
        :param timeout: Lock expiry threshold in seconds (Default=3600).
        """
        file_path, _ = os.path.split(input_file)
        dir_path = file_path or "."
        lock_file_path = _lock_file_path(input_file)
        try:
            self._delete_lock_file(lock_file_path)
        except OSError:
            logger.debug("Failed to remove lock file so calling clean_file_locks.")
            self.clean_file_locks(dir_path, timeout)

    def clean_file_locks(self, dir_path, timeout=3600):
        """
        Clean up stale ``.*.lok`` lock files older than ``timeout`` seconds.

        :param dir_path: Directory path to search for lock files.
        :param timeout: Lock expiry threshold in seconds (Default=3600).
        """
        target_dir = dir_path or "."
        now = datetime.datetime.now()
        for lock_file_path in glob.glob(
            os.path.join(glob.escape(target_dir), ".*.lok")
        ):
            with open(lock_file_path, "r", encoding="utf-8") as fobj:
                create_date_str = (
                    fobj.read().replace("\r", "").replace("\n", "").strip()
                )
            try:
                create_date = datetime.datetime.fromisoformat(create_date_str)
            except ValueError:
                create_date = datetime.datetime.fromtimestamp(
                    os.path.getmtime(lock_file_path)
                )
            if (now - create_date).total_seconds() > timeout:
                self._delete_lock_file(lock_file_path)

    def readTextFileNoNewLines(self, file):
        """
        Read a text file into a single string with newlines and line whitespace stripped.

        :param file: File path to the input file.
        :return: Concatenated file content string.
        """
        with open(file, "r", encoding="utf-8") as data_file:
            return "".join(line.strip() for line in data_file)

    def readTextFile2List(self, file):
        """
        Read a text file into a list of non-empty stripped lines.

        :param file: File path to the input file.
        :return: List of line strings.
        """
        out_list = []
        with open(file, "r", encoding="utf-8") as data_file:
            for line in data_file:
                stripped = line.strip()
                if stripped:
                    out_list.append(stripped)
        return out_list

    def writeList2File(self, dataList, outFile):
        """
        Write a list to a text file, one item per line.

        :param dataList: List of values to write to the output file.
        :param outFile: File path to the output file.
        """
        with open(outFile, "w", encoding="utf-8") as out_fp:
            for item in dataList:
                out_fp.write(f"{item}\n")

    def writeData2File(self, data_val, out_file):
        """
        Write a value (converted via ``str``) followed by a newline to a text file.

        :param data_val: Data to write to the output file.
        :param out_file: File path to the output file.
        """
        with open(out_file, "w", encoding="utf-8") as out_fp:
            out_fp.write(f"{data_val}\n")

    def writeDict2JSON(self, data_dict, out_file):
        """
        Write a dictionary or list to a pretty-printed JSON file.

        :param data_dict: The dict (or list) to write to the output JSON file.
        :param out_file: File path to the output file.
        """
        with open(out_file, "w", encoding="utf-8") as out_fp:
            json.dump(
                data_dict,
                out_fp,
                sort_keys=True,
                indent=4,
                separators=(",", ": "),
                ensure_ascii=False,
            )

    def readJSON2Dict(self, input_file):
        """
        Read a JSON file and return the parsed dict or list.

        :param input_file: Input JSON file path.
        :return: Parsed JSON data structure.
        """
        with open(input_file, "r", encoding="utf-8") as in_fp:
            return json.load(in_fp)

    def check_str(
        self,
        str_val,
        rm_non_ascii=False,
        rm_dashs=False,
        rm_spaces=False,
        rm_punc=False,
    ):
        """
        Sanitize a string by optionally stripping non-ASCII characters, converting
        dashes/spaces to underscores, and removing punctuation.

        :param str_val: Input string to process.
        :param rm_non_ascii: If True, remove non-ASCII characters.
        :param rm_dashs: If True, replace dashes with underscores.
        :param rm_spaces: If True, replace spaces with underscores.
        :param rm_punc: If True, remove punctuation other than ``_`` and ``-``.
        :return: Cleaned string.
        """
        str_val_tmp = "" if str_val is None else str_val.strip()

        if rm_non_ascii:
            allowed = set(
                string.ascii_letters + string.punctuation + string.digits + " "
            )
            str_val_tmp = "".join(c for c in str_val_tmp if c in allowed)

        if rm_dashs:
            str_val_tmp = self.remove_repeated_chars(
                str_val_tmp.replace("-", "_"), "_"
            )

        if rm_spaces:
            str_val_tmp = self.remove_repeated_chars(
                str_val_tmp.replace(" ", "_"), "_"
            )

        if rm_punc:
            for punct in string.punctuation:
                if punct not in ("_", "-"):
                    str_val_tmp = str_val_tmp.replace(punct, "")
            str_val_tmp = self.remove_repeated_chars(str_val_tmp, "_")

        return str_val_tmp

    def remove_repeated_chars(self, str_val, repeat_char):
        """
        Collapse consecutive occurrences of ``repeat_char`` in ``str_val``.

        :param str_val: Input string.
        :param repeat_char: Single character to deduplicate.
        :return: String without consecutive repeats of ``repeat_char``.
        """
        if len(repeat_char) != 1:
            raise ValueError("The repeat character has multiple characters.")
        out_chars = []
        prev_char = ""
        for char in str_val:
            if char == repeat_char:
                if char != prev_char:
                    out_chars.append(char)
            else:
                out_chars.append(char)
            prev_char = char
        return "".join(out_chars)

    def uidGenerator(self, size=6):
        """
        Generate a random hexadecimal UID string of the specified length.

        :param size: Length of the returned string.
        :return: Random UID string.
        """
        return str(uuid.uuid4()).replace("-", "")[:size]


class PBPTTextFileUtils:
    """Text file list I/O helpers."""

    # pylint: disable=invalid-name

    def readTextFile2List(self, file):
        """Read a text file into a list of non-empty stripped lines."""
        return PBPTUtils().readTextFile2List(file)

    def writeList2File(self, data_list, out_file):
        """Write a list to a text file, one item per line."""
        PBPTUtils().writeList2File(data_list, out_file)


class PBPTJSONParseHelper:
    """Gzipped JSON I/O and nested dict lookup helpers."""

    # pylint: disable=invalid-name

    @staticmethod
    def _traverse(json_obj, tree_sequence):
        curr_obj = json_obj
        steps_str = ""
        for tree_step in tree_sequence:
            steps_str = f"{steps_str}:{tree_step}"
            if isinstance(curr_obj, collections.abc.Mapping) and (
                tree_step in curr_obj
            ):
                curr_obj = curr_obj[tree_step]
            else:
                raise KeyError(f"Could not find '{steps_str}'")
        return curr_obj, steps_str

    def readGZIPJSON(self, file_path):
        """Read a gzipped JSON file and return the parsed data structure."""
        with gzip.GzipFile(file_path, "r") as f_in:
            json_bytes = f_in.read()
        return json.loads(json_bytes.decode("utf-8"))

    def writeGZIPJSON(self, data, file_path):
        """Write a data structure to a gzipped JSON file."""
        json_str = json.dumps(
            data,
            sort_keys=True,
            indent=4,
            separators=(",", ": "),
            ensure_ascii=False,
        )
        with gzip.GzipFile(file_path, "w") as fout:
            fout.write(json_str.encode("utf-8"))

    def doesPathExist(self, json_obj, tree_sequence):
        """Test whether a key path exists within a nested dictionary structure."""
        curr_obj = json_obj
        for tree_step in tree_sequence:
            if isinstance(curr_obj, collections.abc.Mapping) and (
                tree_step in curr_obj
            ):
                curr_obj = curr_obj[tree_step]
            else:
                return False
        return True

    def getValueDict(self, json_obj, tree_sequence):
        """Retrieve a nested dictionary value at ``tree_sequence``."""
        curr_obj, _ = self._traverse(json_obj, tree_sequence)
        return dict(curr_obj)

    def getStrValue(self, json_obj, tree_sequence, valid_values=None):
        """Retrieve a string value from a nested dictionary structure."""
        curr_obj, _ = self._traverse(json_obj, tree_sequence)
        if valid_values is not None and curr_obj not in valid_values:
            raise ValueError(f"'{curr_obj}' is not within the list of valid values.")
        return curr_obj

    def getBooleanValue(self, json_obj, tree_sequence):
        """Retrieve a boolean value from a nested dictionary structure."""
        curr_obj, _ = self._traverse(json_obj, tree_sequence)
        if isinstance(curr_obj, bool):
            return curr_obj
        raise ValueError(f"'{curr_obj}' is not 'True' or 'False'.")

    def getDateValue(self, json_obj, tree_sequence, date_format="%Y-%m-%d"):
        """Retrieve a ``datetime.date`` value from a nested dictionary structure."""
        curr_obj, _ = self._traverse(json_obj, tree_sequence)
        if isinstance(date_format, str):
            return datetime.datetime.strptime(curr_obj, date_format).date()
        if isinstance(date_format, list):
            last_err = None
            for fmt_str in date_format:
                try:
                    return datetime.datetime.strptime(curr_obj, fmt_str).date()
                except ValueError as err:
                    last_err = err
            raise ValueError(str(last_err)) from last_err
        raise TypeError("Do not know what the type is of date_format variable.")

    def getDateTimeValue(self, json_obj, tree_sequence, date_time_format="%Y-%m-%d"):
        """Retrieve a ``datetime.datetime`` value from a nested dictionary structure."""
        curr_obj, _ = self._traverse(json_obj, tree_sequence)
        cleaned_val = str(curr_obj).replace("Z", "")
        if isinstance(date_time_format, str):
            return datetime.datetime.strptime(cleaned_val, date_time_format)
        if isinstance(date_time_format, list):
            last_err = None
            for fmt_str in date_time_format:
                try:
                    return datetime.datetime.strptime(cleaned_val, fmt_str)
                except ValueError as err:
                    last_err = err
            raise ValueError(str(last_err)) from last_err
        raise TypeError("Do not know what the type is of date_time_format variable.")

    def getStrListValue(self, json_obj, tree_sequence, valid_values=None):
        """Retrieve a list of string values from a nested dictionary structure."""
        curr_obj, _ = self._traverse(json_obj, tree_sequence)
        if not isinstance(curr_obj, list):
            raise ValueError("Retrieved value is not a list.")
        if valid_values is not None:
            for val in curr_obj:
                if not isinstance(val, str):
                    raise ValueError(f"'{val}' is not of type string.")
                if val not in valid_values:
                    raise ValueError(
                        f"'{val}' is not within the list of valid values."
                    )
        return curr_obj

    def getNumericValue(
        self, json_obj, tree_sequence, valid_lower=None, valid_upper=None
    ):
        """Retrieve a numeric value from a nested dictionary structure."""
        curr_obj, steps_str = self._traverse(json_obj, tree_sequence)
        if not _is_number(curr_obj):
            raise ValueError(f"The identified value is not numeric '{steps_str}'")

        out_value = int(curr_obj) if isinstance(curr_obj, int) else float(curr_obj)

        if valid_lower is not None and out_value < valid_lower:
            raise ValueError(f"'{out_value}' is less than the defined valid range.")
        if valid_upper is not None and out_value > valid_upper:
            raise ValueError(f"'{out_value}' is higher than the defined valid range.")
        return out_value

    def getListValue(self, json_obj, tree_sequence):
        """Retrieve a list value from a nested dictionary structure."""
        curr_obj, _ = self._traverse(json_obj, tree_sequence)
        if not isinstance(curr_obj, list):
            raise ValueError("Retrieved value is not a list.")
        return curr_obj
