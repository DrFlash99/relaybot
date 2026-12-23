# -*- coding: utf-8 -*-

# RelayBot - Simple Relay Service, modules/irc/access.py
#
# Copyright (C) 2023 Matthew Beeching
#
# This file is part of RelayBot.
#
# RelayBot is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# RelayBot is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with RelayBot.  If not, see <http://www.gnu.org/licenses/>.

import core.logging as _logging

log = _logging.log.getChild(__name__)

# Reads the <admin account="..." /> blocks from an <irc> block. Returns None if
# there are none, in which case channel operators are allowed.
def loadadmins(irc):
	admins = irc.findall('./admin')
	if not admins:
		return None

	accounts = []
	for admin in admins:
		if not admin.attrib.get('account'):
			log.warning('IRC admin configuration missing account attribute')
			continue
		accounts.append(admin.attrib['account'].lower())
	return accounts

def isallowed(admins, source):
	if admins is None:
		return 'o' in source['modes']
	return source.get('account', '').lower() in admins
