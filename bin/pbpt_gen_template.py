#! /usr/bin/env python

############################################################################
#  pbpt_gen_template.py
#
#  Copyright 2023 ARCSI.
#
# Purpose:  A script to generate a template for running pb_process_tools
#
# Author: Pete Bunting
# Email: pfb@aber.ac.uk
# Date: 6/1/2023
# Version: 4.1.0
#
############################################################################

from pbprocesstools.pbpt_gen_template import (
    build_arg_parser,
    gen_pb_process_tools_template,
    main,
)

__all__ = ["build_arg_parser", "gen_pb_process_tools_template", "main"]

if __name__ == "__main__":
    raise SystemExit(main())
