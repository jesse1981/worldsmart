# Worldsmart

## Overview

A repository to handle all integrations with the POS vendor: Worldsmart

## Ad-hoc scripts

### Store Refresh

This will grab all registered accounts for a given store ID and attempt to replay them to Worldsmart

    node -e "console.log(require('./index').handler.store_refresh({'store_id':'48149'}));"

### Register batch

This will load a given text file of card numbers to replay to Worldsmart - providing they have registered in Auth0

    node -e "console.log(require('./index').handler.register_batch({}));"

### Audit Sync

    node -e "console.log(require('./index').handler.audit_sync({}));"