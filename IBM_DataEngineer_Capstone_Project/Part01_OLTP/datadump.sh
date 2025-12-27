#!/bin/sh
if mysqldump -u root -p sales sales_data > sales_data_dump.sql
then
    echo "Database dump successful."
else
    echo "Database dump failed."
fi