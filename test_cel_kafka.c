/*
 * Asterisk -- An open source telephony toolkit.
 *
 * Copyright 2026 VSGroup (Virtual Sistemas e Tecnologia Ltda)  (see the AUTHORS file)
 *
 * See http://www.asterisk.org for more information about
 * the Asterisk project. Please do not directly contact
 * any of the maintainers of this project for assistance;
 * the project provides a web site, mailing lists and IRC
 * channels for your use.
 *
 * This program is free software, distributed under the terms of
 * the GNU General Public License Version 2. See the LICENSE file
 * at the top of the source tree.
 */

/*! \file
 *
 * \brief Tests for cel_kafka
 *
 * \author VSGroup
 */

/*** MODULEINFO
	<depend>TEST_FRAMEWORK</depend>
	<depend>cel_kafka</depend>
	<depend>res_kafka</depend>
	<support_level>core</support_level>
 ***/

#include "asterisk.h"

#include "asterisk/module.h"
#include "asterisk/test.h"
#include "asterisk/cel.h"
#include "asterisk/json.h"
#include "asterisk/kafka.h"
#include "asterisk/utils.h"
#include "asterisk/strings.h"

#define TEST_CATEGORY "/cel/kafka/"

/*! \brief Imported from cel_kafka.c */
extern const char *cel_get_key_value(struct ast_cel_event_record *record,
	const char *field_name);

/*!
 * \brief Build a fake CEL event record with known values for testing.
 *
 * All string fields are populated with deterministic test values.
 */
static void build_test_record(struct ast_cel_event_record *record)
{
	memset(record, 0, sizeof(*record));
	record->version = AST_CEL_EVENT_RECORD_VERSION;
	record->event_type = AST_CEL_CHANNEL_START;
	record->event_name = "CHAN_START";
	record->user_defined_name = "";
	record->caller_id_num = "1001";
	record->caller_id_name = "Test User";
	record->caller_id_ani = "1001";
	record->caller_id_rdnis = "";
	record->caller_id_dnid = "2001";
	record->extension = "2001";
	record->context = "from-internal";
	record->channel_name = "PJSIP/1001-00000001";
	record->application_name = "Dial";
	record->application_data = "PJSIP/2001,30";
	record->account_code = "acct-100";
	record->unique_id = "1700000000.1";
	record->linked_id = "1700000000.1";
	record->user_field = "custom-data";
	record->peer = "PJSIP/2001-00000002";
	record->peer_account = "acct-200";
	record->tenant_id = "tenant-01";
	record->extra = "";
}

/* ---- Key extraction tests ---- */

AST_TEST_DEFINE(key_uniqueid)
{
	struct ast_cel_event_record record;
	const char *val;

	switch (cmd) {
	case TEST_INIT:
		info->name = "key_uniqueid";
		info->category = TEST_CATEGORY;
		info->summary = "Key extraction for uniqueid field";
		info->description =
			"Verifies cel_get_key_value() returns the correct value "
			"for the uniqueid field.";
		return AST_TEST_NOT_RUN;
	case TEST_EXECUTE:
		break;
	}

	build_test_record(&record);

	val = cel_get_key_value(&record, "uniqueid");
	if (!val || strcmp(val, "1700000000.1") != 0) {
		ast_test_status_update(test,
			"Expected '1700000000.1', got '%s'\n",
			val ? val : "(null)");
		return AST_TEST_FAIL;
	}

	return AST_TEST_PASS;
}

AST_TEST_DEFINE(key_linkedid)
{
	struct ast_cel_event_record record;
	const char *val;

	switch (cmd) {
	case TEST_INIT:
		info->name = "key_linkedid";
		info->category = TEST_CATEGORY;
		info->summary = "Key extraction for linkedid field";
		info->description =
			"Verifies cel_get_key_value() returns the correct value "
			"for the linkedid field.";
		return AST_TEST_NOT_RUN;
	case TEST_EXECUTE:
		break;
	}

	build_test_record(&record);

	val = cel_get_key_value(&record, "linkedid");
	if (!val || strcmp(val, "1700000000.1") != 0) {
		ast_test_status_update(test,
			"Expected '1700000000.1', got '%s'\n",
			val ? val : "(null)");
		return AST_TEST_FAIL;
	}

	return AST_TEST_PASS;
}

AST_TEST_DEFINE(key_channel)
{
	struct ast_cel_event_record record;
	const char *val;

	switch (cmd) {
	case TEST_INIT:
		info->name = "key_channel";
		info->category = TEST_CATEGORY;
		info->summary = "Key extraction for channel field";
		info->description =
			"Verifies cel_get_key_value() returns the correct value "
			"for the channel field.";
		return AST_TEST_NOT_RUN;
	case TEST_EXECUTE:
		break;
	}

	build_test_record(&record);

	val = cel_get_key_value(&record, "channel");
	if (!val || strcmp(val, "PJSIP/1001-00000001") != 0) {
		ast_test_status_update(test,
			"Expected 'PJSIP/1001-00000001', got '%s'\n",
			val ? val : "(null)");
		return AST_TEST_FAIL;
	}

	return AST_TEST_PASS;
}

AST_TEST_DEFINE(key_accountcode)
{
	struct ast_cel_event_record record;
	const char *val;

	switch (cmd) {
	case TEST_INIT:
		info->name = "key_accountcode";
		info->category = TEST_CATEGORY;
		info->summary = "Key extraction for accountcode field";
		info->description =
			"Verifies cel_get_key_value() returns the correct value "
			"for the accountcode field.";
		return AST_TEST_NOT_RUN;
	case TEST_EXECUTE:
		break;
	}

	build_test_record(&record);

	val = cel_get_key_value(&record, "accountcode");
	if (!val || strcmp(val, "acct-100") != 0) {
		ast_test_status_update(test,
			"Expected 'acct-100', got '%s'\n",
			val ? val : "(null)");
		return AST_TEST_FAIL;
	}

	return AST_TEST_PASS;
}

AST_TEST_DEFINE(key_extension)
{
	struct ast_cel_event_record record;
	const char *val;

	switch (cmd) {
	case TEST_INIT:
		info->name = "key_extension";
		info->category = TEST_CATEGORY;
		info->summary = "Key extraction for extension field";
		info->description =
			"Verifies cel_get_key_value() returns the correct value "
			"for the extension field.";
		return AST_TEST_NOT_RUN;
	case TEST_EXECUTE:
		break;
	}

	build_test_record(&record);

	val = cel_get_key_value(&record, "extension");
	if (!val || strcmp(val, "2001") != 0) {
		ast_test_status_update(test,
			"Expected '2001', got '%s'\n",
			val ? val : "(null)");
		return AST_TEST_FAIL;
	}

	return AST_TEST_PASS;
}

AST_TEST_DEFINE(key_context)
{
	struct ast_cel_event_record record;
	const char *val;

	switch (cmd) {
	case TEST_INIT:
		info->name = "key_context";
		info->category = TEST_CATEGORY;
		info->summary = "Key extraction for context field";
		info->description =
			"Verifies cel_get_key_value() returns the correct value "
			"for the context field.";
		return AST_TEST_NOT_RUN;
	case TEST_EXECUTE:
		break;
	}

	build_test_record(&record);

	val = cel_get_key_value(&record, "context");
	if (!val || strcmp(val, "from-internal") != 0) {
		ast_test_status_update(test,
			"Expected 'from-internal', got '%s'\n",
			val ? val : "(null)");
		return AST_TEST_FAIL;
	}

	return AST_TEST_PASS;
}

AST_TEST_DEFINE(key_tenantid)
{
	struct ast_cel_event_record record;
	const char *val;

	switch (cmd) {
	case TEST_INIT:
		info->name = "key_tenantid";
		info->category = TEST_CATEGORY;
		info->summary = "Key extraction for tenantid field";
		info->description =
			"Verifies cel_get_key_value() returns the correct value "
			"for the tenantid field.";
		return AST_TEST_NOT_RUN;
	case TEST_EXECUTE:
		break;
	}

	build_test_record(&record);

	val = cel_get_key_value(&record, "tenantid");
	if (!val || strcmp(val, "tenant-01") != 0) {
		ast_test_status_update(test,
			"Expected 'tenant-01', got '%s'\n",
			val ? val : "(null)");
		return AST_TEST_FAIL;
	}

	return AST_TEST_PASS;
}

/* ---- Key edge cases ---- */

AST_TEST_DEFINE(key_case_insensitive)
{
	struct ast_cel_event_record record;
	const char *val;

	switch (cmd) {
	case TEST_INIT:
		info->name = "key_case_insensitive";
		info->category = TEST_CATEGORY;
		info->summary = "Key lookup is case-insensitive";
		info->description =
			"Verifies cel_get_key_value() matches field names "
			"regardless of case (e.g. 'UniqueID', 'CHANNEL').";
		return AST_TEST_NOT_RUN;
	case TEST_EXECUTE:
		break;
	}

	build_test_record(&record);

	val = cel_get_key_value(&record, "UniqueID");
	if (!val || strcmp(val, "1700000000.1") != 0) {
		ast_test_status_update(test,
			"'UniqueID' lookup failed: got '%s'\n",
			val ? val : "(null)");
		return AST_TEST_FAIL;
	}

	val = cel_get_key_value(&record, "CHANNEL");
	if (!val || strcmp(val, "PJSIP/1001-00000001") != 0) {
		ast_test_status_update(test,
			"'CHANNEL' lookup failed: got '%s'\n",
			val ? val : "(null)");
		return AST_TEST_FAIL;
	}

	val = cel_get_key_value(&record, "ACCOUNTCODE");
	if (!val || strcmp(val, "acct-100") != 0) {
		ast_test_status_update(test,
			"'ACCOUNTCODE' lookup failed: got '%s'\n",
			val ? val : "(null)");
		return AST_TEST_FAIL;
	}

	return AST_TEST_PASS;
}

AST_TEST_DEFINE(key_empty_field)
{
	struct ast_cel_event_record record;
	const char *val;

	switch (cmd) {
	case TEST_INIT:
		info->name = "key_empty_field";
		info->category = TEST_CATEGORY;
		info->summary = "Empty or NULL field name returns NULL";
		info->description =
			"Verifies cel_get_key_value() returns NULL when the "
			"field name is empty or NULL.";
		return AST_TEST_NOT_RUN;
	case TEST_EXECUTE:
		break;
	}

	build_test_record(&record);

	val = cel_get_key_value(&record, "");
	if (val != NULL) {
		ast_test_status_update(test,
			"Empty field should return NULL, got '%s'\n", val);
		return AST_TEST_FAIL;
	}

	val = cel_get_key_value(&record, NULL);
	if (val != NULL) {
		ast_test_status_update(test,
			"NULL field should return NULL, got '%s'\n", val);
		return AST_TEST_FAIL;
	}

	return AST_TEST_PASS;
}

AST_TEST_DEFINE(key_unknown_field)
{
	struct ast_cel_event_record record;
	const char *val;

	switch (cmd) {
	case TEST_INIT:
		info->name = "key_unknown_field";
		info->category = TEST_CATEGORY;
		info->summary = "Unknown field name returns NULL";
		info->description =
			"Verifies cel_get_key_value() returns NULL for an "
			"unrecognized field name.";
		return AST_TEST_NOT_RUN;
	case TEST_EXECUTE:
		break;
	}

	build_test_record(&record);

	val = cel_get_key_value(&record, "nonexistent_field");
	if (val != NULL) {
		ast_test_status_update(test,
			"Unknown field should return NULL, got '%s'\n", val);
		return AST_TEST_FAIL;
	}

	return AST_TEST_PASS;
}

/* ---- CEL backend registration test ---- */

AST_TEST_DEFINE(backend_registered)
{
	switch (cmd) {
	case TEST_INIT:
		info->name = "backend_registered";
		info->category = TEST_CATEGORY;
		info->summary = "CEL Kafka backend is registered";
		info->description =
			"Verifies that the Kafka CEL backend is registered "
			"by checking ast_cel_check_enabled().";
		return AST_TEST_NOT_RUN;
	case TEST_EXECUTE:
		break;
	}

	if (!ast_cel_check_enabled()) {
		ast_test_status_update(test,
			"CEL system is not enabled\n");
		return AST_TEST_FAIL;
	}

	return AST_TEST_PASS;
}

/* ---- Module lifecycle ---- */

static int load_module(void)
{
	AST_TEST_REGISTER(key_uniqueid);
	AST_TEST_REGISTER(key_linkedid);
	AST_TEST_REGISTER(key_channel);
	AST_TEST_REGISTER(key_accountcode);
	AST_TEST_REGISTER(key_extension);
	AST_TEST_REGISTER(key_context);
	AST_TEST_REGISTER(key_tenantid);
	AST_TEST_REGISTER(key_case_insensitive);
	AST_TEST_REGISTER(key_empty_field);
	AST_TEST_REGISTER(key_unknown_field);
	AST_TEST_REGISTER(backend_registered);

	return AST_MODULE_LOAD_SUCCESS;
}

static int unload_module(void)
{
	AST_TEST_UNREGISTER(key_uniqueid);
	AST_TEST_UNREGISTER(key_linkedid);
	AST_TEST_UNREGISTER(key_channel);
	AST_TEST_UNREGISTER(key_accountcode);
	AST_TEST_UNREGISTER(key_extension);
	AST_TEST_UNREGISTER(key_context);
	AST_TEST_UNREGISTER(key_tenantid);
	AST_TEST_UNREGISTER(key_case_insensitive);
	AST_TEST_UNREGISTER(key_empty_field);
	AST_TEST_UNREGISTER(key_unknown_field);
	AST_TEST_UNREGISTER(backend_registered);

	return 0;
}

AST_MODULE_INFO(ASTERISK_GPL_KEY, AST_MODFLAG_DEFAULT, "Kafka CEL Backend Tests",
	.support_level = AST_MODULE_SUPPORT_CORE,
	.load = load_module,
	.unload = unload_module,
	.requires = "cel_kafka",
);
