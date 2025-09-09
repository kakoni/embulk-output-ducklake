#!/bin/bash
HTTPS_PROXY=http://localhost:8080 java -jar vendor/embulk/embulk.jar run -Ibuild/gemContents/lib ./example/test_input.yml
