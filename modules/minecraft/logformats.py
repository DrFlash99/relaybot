# -*- coding: utf-8 -*-

# RelayBot - Simple Relay Service, modules/minecraft/logformats.py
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

import re

# Log formats of the different types of Minecraft servers. parse() turns a line
# from the log into a dict with the time, thread, level and message, or None if
# the line is not a log message. The optional 'events' key limits the events that
# the message can cause.

class VanillaFormat:
	linere = re.compile(r'^\[(?P<time>[^\]]+)\] \[(?P<thread>[^\]]+?)(?: #[0-9]+)?/(?P<level>[A-Z]+)\]: (?P<message>[^\r\n]+)$')

	def parse(self, line):
		match = self.linere.match(line)
		if not match:
			return None

		msg = match.groupdict()
		if msg['message'].startswith('System chat: '):
			msg['message'] = msg['message'][13:]
		return msg

class PaperFormat(VanillaFormat):
	def parse(self, line):
		msg = super().parse(line)

		# Some chat messages are logged from separate chat threads
		if msg and msg['thread'].startswith('Async Chat Thread'):
			msg['thread'] = 'Server thread'
			msg['events'] = ['MESSAGE', 'ACTION']
		return msg

class NeoForgeFormat(VanillaFormat):
	# Has an additional field with the name of the logger
	linere = re.compile(r'^\[(?P<time>[^\]]+)\] \[(?P<thread>[^\]]+?)(?: #[0-9]+)?/(?P<level>[A-Z]+)\] \[(?P<logger>[^\]]*)\]: (?P<message>[^\r\n]+)$')
	serverre = re.compile(r'^(?:net\.minecraft\.server\.|minecraft/)(?:dedicated\.)?(?:MinecraftServer|DedicatedServer)/?$')

	def parse(self, line):
		msg = super().parse(line)

		# Mods can log lines that look like chat, those have a different logger
		if msg and not self.serverre.match(msg['logger']):
			msg['events'] = ['PLAYER_IP', 'PLAYER_UUID', 'WHITELIST_FAIL']
		return msg

formats = {
	'vanilla': VanillaFormat,
	'paper': PaperFormat,
	'neoforge': NeoForgeFormat
	}
