set cuckoo_base_overrides {
    swap-debug-evict-keys 0
    swap-cuckoo-filter-estimated-keys 64
    swap-cuckoo-filter-bit-per-key 8
}

proc cuckoo_used_memory {r {db 0}} {
    get_info_property $r swap swap_cuckoo_filter$db used_memory
}

proc cuckoo_tags {r {db 0}} {
    get_info_property $r swap swap_cuckoo_filter$db tags
}

proc cuckoo_enabled {r} {
    lindex [$r config get swap-cuckoo-filter-enabled] 1
}

proc cuckoo_config {r name} {
    lindex [$r config get $name] 1
}

proc cuckoo_evict_all {r keys {db 0}} {
    set step 1000
    for {set i 0} {$i < [llength $keys]} {incr i $step} {
        $r swap.evict {*}[lrange $keys $i [expr {$i + $step - 1}]]
    }
    set n [get_info_property $r keyspace db$db keys]
    if {$n eq ""} {set n 0}
    set _ $n
}

proc cuckoo_make_cold {r prefix start end {keep_every 0} {db 0}} {
    if {$db} {$r select $db}
    set keys {}
    set kvs {}
    for {set i $start} {$i < $end} {incr i} {
        if {$keep_every && $i % $keep_every == 0} continue
        lappend keys $prefix$i
        lappend kvs $prefix$i val$i
        if {[llength $kvs] >= 1000} {
            $r mset {*}$kvs
            set kvs {}
        }
    }
    if {[llength $kvs]} {$r mset {*}$kvs}
    wait_for_condition 600 50 {
        [cuckoo_evict_all $r $keys $db] == 0
    } else {
        fail "keys $prefix\[$start,$end) in db$db didn't turn cold"
    }
    if {$db} {$r select 0}
}

proc cuckoo_evict_one {r key} {
    $r swap.evict $key
    wait_key_cold $r $key
}

proc cuckoo_assert_readable {r prefix start end {step 1}} {
    for {set i $start} {$i < $end} {incr i $step} {
        set v [$r get $prefix$i]
        if {$v ne "val$i"} {
            fail "$prefix$i: expected val$i, got '$v' (cuckoo filter false negative?)"
        }
    }
}

proc cuckoo_del_except {r prefix start end keep_every} {
    set deleted 0
    set keys {}
    for {set i $start} {$i < $end} {incr i} {
        if {$keep_every && $i % $keep_every == 0} continue
        lappend keys $prefix$i
        if {[llength $keys] >= 1000} {
            incr deleted [$r del {*}$keys]
            set keys {}
        }
    }
    if {[llength $keys]} {incr deleted [$r del {*}$keys]}
    set _ $deleted
}

proc cuckoo_leave_sparse {r prefix} {
    assert_equal 1980 [cuckoo_del_except $r $prefix 0 2000 100]
    assert_equal 20 [$r dbsize]
    assert_equal 20 [cuckoo_tags $r]
}

proc cuckoo_enable_shrink {r} {
    $r config set swap-cuckoo-filter-shrink-stable-checks 1
    $r config set swap-cuckoo-filter-shrink-cpu-percent 25
    $r config set swap-cuckoo-filter-shrink-enabled yes
}

proc cuckoo_wait_memory_settled {r before} {
    set prev [cuckoo_used_memory $r]
    for {set i 0} {$i < 60} {incr i} {
        after 500
        set cur [cuckoo_used_memory $r]
        # An unchanged sample before the first shrink is not progress.
        if {$cur < $before && $cur == $prev} {return $cur}
        set prev $cur
    }
    fail "cuckoo filter memory did not settle below $before bytes: $cur"
}

proc cuckoo_sync_rordb {slave} {
    $slave slaveof [srv -1 host] [srv -1 port]
    wait_for_sync $slave
    assert {[count_log_message 0 "loading in rordb mode"] > 0}
}

proc cuckoo_expect_load_failure {slave} {
    set config [lindex $::servers end]
    $slave slaveof [srv -1 host] [srv -1 port]
    wait_for_log_messages 0 {"*Short read or OOM loading DB*"} 0 200 50
    assert {[count_log_message 0 "loading in rordb mode"] > 0}
    wait_for_condition 200 50 {
        ![is_alive $config]
    } else {
        fail "slave did not exit after rejecting the RORDB"
    }
}

foreach policy {geometric capped} {
    set opts [concat $cuckoo_base_overrides [list swap-cuckoo-filter-expansion-policy $policy]]
    start_server [list tags {"cuckoo filter"} overrides $opts] {
        test "cuckoo filter: $policy repeated eviction, overwrite and deletion" {
            r flushdb
            r set cf_key original
            for {set i 0} {$i < 5} {incr i} {
                cuckoo_evict_one r cf_key
                assert_equal 1 [cuckoo_tags r]
                assert_equal original [r get cf_key]
                assert_equal 0 [cuckoo_tags r]
            }
            cuckoo_evict_one r cf_key
            assert_equal OK [r set cf_key updated]
            assert_equal 0 [cuckoo_tags r]
            assert_equal 1 [r dbsize]
            cuckoo_evict_one r cf_key
            assert_equal updated [r get cf_key]
            cuckoo_evict_one r cf_key
            assert_equal 1 [r del cf_key]
            assert_equal 0 [r del cf_key]
            assert_equal 0 [r exists cf_key]
            assert_equal 0 [cuckoo_tags r]
            assert_equal 0 [r dbsize]
        }

        test "cuckoo filter: $policy expired cold key can be reused" {
            r flushdb
            r psetex cf_ttl 1000 old
            cuckoo_evict_one r cf_ttl
            assert_equal 1 [cuckoo_tags r]
            # Do not GET before the deadline, which would warm the key.
            after 1050
            assert_equal {} [r get cf_ttl]
            assert_equal 0 [cuckoo_tags r]
            assert_equal 0 [r dbsize]
            r set cf_ttl new
            cuckoo_evict_one r cf_ttl
            assert_equal 1 [cuckoo_tags r]
            assert_equal new [r get cf_ttl]
        }

        test "cuckoo filter: $policy expansion and flushdb preserve only newly written keys" {
            r flushdb
            cuckoo_make_cold r cf_flush_ 0 10
            set initial [cuckoo_used_memory r]
            cuckoo_make_cold r cf_flush_ 10 300
            assert_equal 300 [cuckoo_tags r]
            assert {[cuckoo_used_memory r] > $initial}
            cuckoo_assert_readable r cf_flush_ 0 300 2
            assert_equal 150 [cuckoo_tags r]
            r flushdb
            assert_equal 0 [r dbsize]
            assert_equal {} [cuckoo_tags r]
            cuckoo_make_cold r cf_flush_ 0 10
            assert_equal $initial [cuckoo_used_memory r]
            assert_equal 10 [cuckoo_tags r]
            assert_equal 0 [r exists cf_flush_198 cf_flush_199]
            cuckoo_assert_readable r cf_flush_ 0 10
            assert_equal 0 [cuckoo_tags r]
        }
    }
}

foreach {policy description} {
    geometric {geometric limit turns the filter off without losing keys}
    capped {capped expansion keeps the filter enabled at 6000 keys}
} {
    set opts [concat $cuckoo_base_overrides [list swap-cuckoo-filter-expansion-policy $policy \
        swap-cuckoo-filter-max-table-size 256]]
    start_server [list tags {"cuckoo filter"} overrides $opts] {
        test "cuckoo filter: $description" {
            cuckoo_make_cold r cf_limit_ 0 6000
            assert_equal 6000 [r dbsize]
            if {$policy eq "geometric"} {
                assert_equal no [cuckoo_enabled r]
                assert_equal {} [cuckoo_tags r]
            } else {
                assert_equal yes [cuckoo_enabled r]
                assert_equal 6000 [cuckoo_tags r]
            }
            cuckoo_assert_readable r cf_limit_ 0 6000
        }
    }
}

proc cuckoo_shrink_rounds_case {cuckoo_base_overrides bits policy cap} {
    set opts [dict replace $cuckoo_base_overrides swap-cuckoo-filter-bit-per-key $bits \
        swap-cuckoo-filter-expansion-policy $policy swap-cuckoo-filter-max-table-size $cap]
    set name_prefix [expr {$bits == 8 ? "" : "bit-per-key $bits "}]
    start_server [list tags {"cuckoo filter"} overrides $opts] {
        test "cuckoo filter: ${name_prefix}$policy cap $cap shrinks and re-expands for five rounds" {
            cuckoo_make_cold r cf_shrink_ 0 1
            set initial [cuckoo_used_memory r]
            for {set round 0} {$round < 5} {incr round} {
                # Keep the 20 survivors cold while the other 1980 keys return.
                cuckoo_make_cold r cf_shrink_ 1 2000 [expr {$round ? 100 : 0}]
                assert_equal yes [cuckoo_enabled r]
                assert_equal 2000 [cuckoo_tags r]
                assert {[cuckoo_used_memory r] > $initial}
                cuckoo_leave_sparse r cf_shrink_
                cuckoo_enable_shrink r
                wait_for_condition 200 50 {
                    [cuckoo_used_memory r] == $initial
                } else {
                    fail "round $round: shrink stalled at [cuckoo_used_memory r] bytes"
                }
                r config set swap-cuckoo-filter-shrink-enabled no
                assert_equal 20 [cuckoo_tags r]
                assert_equal 0 [r exists cf_shrink_1 cf_shrink_1999]
            }
            assert_equal OK [r swap.debug rordb reload]
            assert_equal 20 [r dbsize]
            assert_equal 20 [cuckoo_tags r]
            cuckoo_assert_readable r cf_shrink_ 0 2000 100
            assert_equal 0 [cuckoo_tags r]
        }
    }
}

foreach {policy cap} {geometric 4096 capped 4096 capped 256} {
    set opts [concat $cuckoo_base_overrides [list swap-cuckoo-filter-expansion-policy $policy \
        swap-cuckoo-filter-max-table-size $cap]]
    cuckoo_shrink_rounds_case $cuckoo_base_overrides 8 $policy $cap

    start_server [list tags {"cuckoo filter"} overrides $opts] {
        test "cuckoo filter: $policy cap $cap writes during shrink preserve all survivors" {
            cuckoo_make_cold r cf_bg_ 0 2000
            set initial [cuckoo_used_memory r]
            cuckoo_leave_sparse r cf_bg_
            cuckoo_enable_shrink r
            for {set round 0} {$round < 20} {incr round} {
                cuckoo_make_cold r cf_fg_${round}_ 0 50
                for {set i 1} {$i < 50} {incr i 2} {
                    assert_equal 1 [r del cf_fg_${round}_$i]
                }
                after 50
            }
            assert {[cuckoo_used_memory r] < $initial}
            assert_equal 520 [r dbsize]
            assert_equal 520 [cuckoo_tags r]
            cuckoo_assert_readable r cf_bg_ 0 2000 100
            for {set round 0} {$round < 20} {incr round} {
                cuckoo_assert_readable r cf_fg_${round}_ 0 50 2
                assert_equal {} [r get cf_fg_${round}_1]
            }
            assert_equal 0 [cuckoo_tags r]
            r config set swap-cuckoo-filter-shrink-enabled no
        }
    }

    start_server [list tags {"cuckoo filter"} overrides $opts] {
        test "cuckoo filter: $policy cap $cap mixed lookups during shrink avoid false negatives" {
            r config set hz 5
            r config set swap-cuckoo-filter-shrink-stable-checks 1
            r config set swap-cuckoo-filter-shrink-cpu-percent 1
            for {set cycle 0} {$cycle < 3} {incr cycle} {
                r flushdb
                set prefix "cf_mix_${cycle}_[randomInt 1000000000]_"
                cuckoo_make_cold r $prefix 0 1
                set initial [cuckoo_used_memory r]
                cuckoo_make_cold r $prefix 1 3000
                set full [cuckoo_used_memory r]
                assert_equal 2990 [cuckoo_del_except r $prefix 0 3000 300]
                assert_equal 10 [cuckoo_tags r]

                # Cron drops at most one table per tick. Start after the first drop.
                r config set swap-cuckoo-filter-shrink-enabled yes
                wait_for_condition 200 10 {
                    [cuckoo_used_memory r] < $full
                } else {fail "$prefix: shrink did not start"}

                set added {}
                for {set round 0} {$round < 10} {incr round} {
                    set first [expr {3000 + 2 * $round}]
                    cuckoo_make_cold r $prefix $first [expr {$first + 2}]
                    set drop [randomInt 2]
                    set deleted $prefix[expr {$first + $drop}]
                    assert_equal 1 [r del $deleted]
                    assert_equal {} [r get $deleted]
                    lappend added [expr {$first + 1 - $drop}]

                    # GET warms both samples. Evict them before the next round.
                    set old [expr {300 * [randomInt 10]}]
                    set new [lindex $added [randomInt [llength $added]]]
                    foreach id [list $old $new] {
                        cuckoo_assert_readable r $prefix $id [expr {$id + 1}]
                    }
                    if {$round == 0 && [cuckoo_used_memory r] <= $initial} {
                        fail "$prefix: shrink finished before the first mixed lookup completed"
                    }
                    set keys [list $prefix$old $prefix$new]
                    wait_for_condition 100 10 {
                        [cuckoo_evict_all r $keys] == 0
                    } else {fail "$prefix round $round: samples did not turn cold"}
                    assert_equal [expr {11 + $round}] [cuckoo_tags r]
                }

                wait_for_condition 300 50 {
                    [cuckoo_used_memory r] == $initial
                } else {fail "$prefix: shrink did not finish"}
                r config set swap-cuckoo-filter-shrink-enabled no
                assert_equal 20 [r dbsize]
                assert_equal 20 [cuckoo_tags r]
                cuckoo_assert_readable r $prefix 0 3000 300
                foreach id $added {
                    cuckoo_assert_readable r $prefix $id [expr {$id + 1}]
                }
                assert_equal 0 [cuckoo_tags r]
            }
        }
    }
}

foreach {policy cap} {geometric 4096 capped 256} {
    set opts [concat $cuckoo_base_overrides [list swap-cuckoo-filter-expansion-policy $policy \
        swap-cuckoo-filter-max-table-size $cap]]
    start_server [list tags {"cuckoo filter"} overrides $opts] {
        test "cuckoo filter: $policy cap $cap partial shrink, re-expand and shrink again" {
            cuckoo_make_cold r cf_part_ 0 1
            set initial [cuckoo_used_memory r]
            cuckoo_make_cold r cf_part_ 1 3000
            set full [cuckoo_used_memory r]
            cuckoo_del_except r cf_part_ 0 3000 10
            assert_equal 300 [cuckoo_tags r]
            cuckoo_enable_shrink r
            set settled [cuckoo_wait_memory_settled r $full]
            assert {$settled > $initial && $settled < $full}
            for {set round 0} {$round < 3} {incr round} {
                r config set swap-cuckoo-filter-shrink-enabled no
                cuckoo_make_cold r cf_part_rx${round}_ 0 3000
                set expanded [cuckoo_used_memory r]
                assert {$expanded > $settled}
                assert_equal 3300 [cuckoo_tags r]
                cuckoo_del_except r cf_part_rx${round}_ 0 3000 0
                assert_equal 300 [cuckoo_tags r]
                cuckoo_enable_shrink r
                set settled [cuckoo_wait_memory_settled r $expanded]
                assert {$settled > $initial && $settled < $expanded}
                assert_equal 300 [cuckoo_tags r]
            }
            cuckoo_del_except r cf_part_ 0 3000 200
            assert_equal 15 [cuckoo_tags r]
            wait_for_condition 100 50 {
                [cuckoo_used_memory r] == $initial
            } else {
                fail "shrink stalled at [cuckoo_used_memory r] bytes"
            }
            r config set swap-cuckoo-filter-shrink-enabled no
            cuckoo_assert_readable r cf_part_ 0 3000 200
            assert_equal 0 [cuckoo_tags r]
        }
    }
}

start_server [list tags {"cuckoo filter"} overrides $cuckoo_base_overrides] {
    test {cuckoo filter: shrink waits for stable checks and honors start/stop percent} {
        cuckoo_make_cold r cf_thr_ 0 1
        set initial [cuckoo_used_memory r]
        cuckoo_make_cold r cf_thr_ 1 2000
        cuckoo_leave_sparse r cf_thr_
        set sparse [cuckoo_used_memory r]
        assert {$sparse > $initial}

        assert_equal 120 [cuckoo_config r swap-cuckoo-filter-shrink-stable-checks]
        r config set swap-cuckoo-filter-shrink-cpu-percent 25
        r config set swap-cuckoo-filter-shrink-enabled yes
        after 2000
        assert_equal $sparse [cuckoo_used_memory r]

        r config set swap-cuckoo-filter-shrink-start-percent 0
        r config set swap-cuckoo-filter-shrink-stable-checks 1
        after 1000
        assert_equal $sparse [cuckoo_used_memory r]

        r config set swap-cuckoo-filter-shrink-stop-percent 0
        r config set swap-cuckoo-filter-shrink-start-percent 40
        after 1000
        assert_equal $sparse [cuckoo_used_memory r]

        r config set swap-cuckoo-filter-shrink-stop-percent 80
        wait_for_condition 100 50 {
            [cuckoo_used_memory r] == $initial
        } else {
            fail "shrink stalled at [cuckoo_used_memory r] bytes"
        }
        r config set swap-cuckoo-filter-shrink-enabled no
        assert_equal 20 [cuckoo_tags r]
        cuckoo_assert_readable r cf_thr_ 0 2000 100
        assert_equal 0 [cuckoo_tags r]
    }
}

start_server [list tags {"cuckoo filter"} overrides [concat $cuckoo_base_overrides {
    hz 500
    swap-cuckoo-filter-expansion-policy capped
    swap-cuckoo-filter-max-table-size 64mb
}]] {
    test {cuckoo filter: bgsave freezes shrink and writes while frozen cancel it safely} {
        cuckoo_make_cold r cf_bgs_ 0 1
        set initial [cuckoo_used_memory r]
        cuckoo_make_cold r cf_bgs_ 1 30000
        cuckoo_del_except r cf_bgs_ 0 30000 2000
        assert_equal 15 [cuckoo_tags r]

        r config set swap-cuckoo-filter-shrink-stable-checks 1
        r config set swap-cuckoo-filter-shrink-cpu-percent 1
        r config set swap-cuckoo-filter-shrink-enabled yes
        after 150
        r config set rdb-key-save-delay 3000000
        r bgsave
        wait_for_condition 50 100 {
            [s rdb_bgsave_in_progress] == 1
        } else {
            fail "bgsave did not start"
        }
        set frozen [cuckoo_used_memory r]
        if {$frozen == $initial} {
            fail "shrink finished before bgsave started, enlarge the data set"
        }
        after 1000
        assert_equal $frozen [cuckoo_used_memory r]

        cuckoo_make_cold r cf_bgw_ 0 25000
        if {[s rdb_bgsave_in_progress] != 1} {
            fail "bgsave finished before the writes, increase rdb-key-save-delay"
        }
        assert_equal 25015 [cuckoo_tags r]
        cuckoo_assert_readable r cf_bgw_ 0 25000
        assert_equal 15 [cuckoo_tags r]

        r config set rdb-key-save-delay 0
        # Redis treats SIGUSR1 as an intentional cancellation, keeping writes enabled.
        exec kill -SIGUSR1 [get_child_pid 0]
        wait_for_condition 100 100 {
            [s rdb_bgsave_in_progress] == 0
        } else {
            fail "bgsave child did not exit"
        }
        cuckoo_del_except r cf_bgw_ 0 25000 0
        r config set swap-cuckoo-filter-shrink-cpu-percent 25
        wait_for_condition 100 100 {
            [cuckoo_used_memory r] == $initial
        } else {
            fail "shrink stalled at [cuckoo_used_memory r] bytes after bgsave"
        }
        r config set swap-cuckoo-filter-shrink-enabled no
        assert_equal 15 [cuckoo_tags r]
        cuckoo_assert_readable r cf_bgs_ 0 30000 2000
        assert_equal 0 [cuckoo_tags r]
    }
}

start_server [list tags {"cuckoo filter"} overrides $cuckoo_base_overrides] {
    test {cuckoo filter: filters in db0 and db1 both shrink} {
        foreach db {0 1} {
            cuckoo_make_cold r cf_mdb_ 0 2000 0 $db
            r select $db
            cuckoo_del_except r cf_mdb_ 0 2000 100
            assert_equal 20 [r dbsize]
        }
        r select 0
        foreach db {0 1} {
            assert_equal 20 [cuckoo_tags r $db]
            assert {[cuckoo_used_memory r $db] > 64}
        }
        cuckoo_enable_shrink r
        wait_for_condition 100 50 {
            [cuckoo_used_memory r 0] == 64 && [cuckoo_used_memory r 1] == 64
        } else {
            fail "shrink stalled: db0 [cuckoo_used_memory r 0], db1 [cuckoo_used_memory r 1]"
        }
        r config set swap-cuckoo-filter-shrink-enabled no
        foreach db {0 1} {
            assert_equal 20 [cuckoo_tags r $db]
            r select $db
            cuckoo_assert_readable r cf_mdb_ 0 2000 100
            assert_equal 0 [cuckoo_tags r $db]
        }
        r select 0
    }
}

foreach bits {12 16 32} {
    foreach {policy cap} {geometric 4096 capped 256} {
        cuckoo_shrink_rounds_case $cuckoo_base_overrides $bits $policy $cap
    }
}

foreach {policy cap} {geometric 4096 capped 4096 capped 256} {
    set opts [concat $cuckoo_base_overrides [list swap-cuckoo-filter-expansion-policy $policy \
        swap-cuckoo-filter-max-table-size $cap]]
    start_server [list tags {"cuckoo filter rordb"} overrides $opts] {
        start_server [list overrides $opts] {
            set master [srv -1 client]
            set slave [srv 0 client]
            test "cuckoo filter rordb: $policy cap $cap restores the same tables" {
                cuckoo_make_cold $master cf_same_ 0 2000
                assert_equal 2000 [cuckoo_tags $master]
                set mem [cuckoo_used_memory $master]
                cuckoo_sync_rordb $slave
                assert_equal yes [cuckoo_enabled $slave]
                assert_equal 2000 [cuckoo_tags $slave]
                assert_equal $mem [cuckoo_used_memory $slave]
                cuckoo_assert_readable $slave cf_same_ 0 2000
                assert_equal 0 [cuckoo_tags $slave]
                $slave slaveof no one
            }
        }
    }
}

proc cuckoo_rordb_matrix_case {bits size master_keys slave_keys n policy shrink} {
    set opts [list swap-debug-evict-keys 0 swap-cuckoo-filter-bit-per-key $bits \
        swap-cuckoo-filter-expansion-policy $policy \
        swap-cuckoo-filter-max-table-size 4096]
    set master_opts [concat $opts [list swap-cuckoo-filter-estimated-keys $master_keys]]
    set slave_opts [concat $opts [list swap-cuckoo-filter-estimated-keys $slave_keys \
        swap-cuckoo-filter-shrink-enabled $shrink \
        swap-cuckoo-filter-shrink-stable-checks 10000]]
    start_server [list tags {"cuckoo filter rordb"} overrides $master_opts] {
        start_server [list overrides $slave_opts] {
            set master [srv -1 client]
            set slave [srv 0 client]
            test "cuckoo filter rordb: bit-per-key $bits, master table $size, $policy, slave shrink $shrink" {
                assert_equal yes [cuckoo_enabled $slave]
                cuckoo_make_cold $master cf_rordb_ 0 $n
                assert_equal $n [$master dbsize]
                if {$size eq "larger"} {
                    assert_equal $n [cuckoo_tags $master]
                    cuckoo_sync_rordb $slave
                    assert_equal yes [cuckoo_enabled $slave]
                    assert_equal $n [cuckoo_tags $slave]
                    cuckoo_assert_readable $slave cf_rordb_ 0 $n
                    assert_equal 0 [cuckoo_tags $slave]
                    $slave slaveof no one
                } else {
                    assert_equal $n [cuckoo_tags $master]
                    cuckoo_expect_load_failure $slave
                    cuckoo_assert_readable $master cf_rordb_ 0 $n
                }
            }
        }
    }
}

foreach bits {8 12 16 32} {
    foreach {size master_keys slave_keys n} {larger 256 64 3000 smaller 64 1024 300} {
        foreach policy {geometric capped} {
            foreach shrink {no yes} {
                cuckoo_rordb_matrix_case $bits $size $master_keys $slave_keys $n $policy $shrink
            }
        }
    }
}

foreach {master_policy slave_policy} {geometric capped capped geometric} {
    set opts [concat $cuckoo_base_overrides {swap-cuckoo-filter-max-table-size 256}]
    set master_opts [concat $opts [list swap-cuckoo-filter-expansion-policy $master_policy]]
    foreach {mode shrink} {compatible no incompatible no sparse yes} {
        set slave_opts [concat $opts [list swap-cuckoo-filter-expansion-policy $slave_policy \
            swap-cuckoo-filter-shrink-enabled $shrink swap-cuckoo-filter-shrink-stable-checks 10000]]
        start_server [list tags {"cuckoo filter rordb"} overrides $master_opts] {
            start_server [list overrides $slave_opts] {
                set master [srv -1 client]
                set slave [srv 0 client]
                test "cuckoo filter rordb: $master_policy to $slave_policy with $mode tables" {
                    set n [expr {$mode eq "compatible" ? 200 : 2000}]
                    cuckoo_make_cold $master cf_cross_ 0 $n
                    assert_equal $n [cuckoo_tags $master]
                    set master_mem [cuckoo_used_memory $master]
                    if {$mode eq "incompatible"} {
                        cuckoo_expect_load_failure $slave
                        cuckoo_assert_readable $master cf_cross_ 0 $n
                    } else {
                        if {$mode eq "sparse"} {
                            cuckoo_leave_sparse $master cf_cross_
                        }
                        cuckoo_sync_rordb $slave
                        assert_equal yes [cuckoo_enabled $slave]
                        if {$mode eq "sparse"} {
                            assert_equal 20 [cuckoo_tags $slave]
                            assert {[cuckoo_used_memory $slave] < $master_mem}
                            cuckoo_assert_readable $slave cf_cross_ 0 $n 100
                            assert_equal 0 [$slave exists cf_cross_1 cf_cross_1999]
                        } else {
                            assert_equal 200 [cuckoo_tags $slave]
                            assert_equal $master_mem [cuckoo_used_memory $slave]
                            cuckoo_assert_readable $slave cf_cross_ 0 $n
                        }
                        assert_equal 0 [cuckoo_tags $slave]
                        $slave slaveof no one
                    }
                }
            }
        }
    }
}

proc cuckoo_shrink_then_sync_case {cuckoo_base_overrides policy cap slave_shrink reexpand} {
    set opts [concat $cuckoo_base_overrides [list swap-cuckoo-filter-expansion-policy $policy \
        swap-cuckoo-filter-max-table-size $cap]]
    set slave_opts [concat $opts [list swap-cuckoo-filter-shrink-enabled $slave_shrink \
        swap-cuckoo-filter-shrink-stable-checks 1 swap-cuckoo-filter-shrink-cpu-percent 25]]
    set what [expr {$reexpand ? "shrunk and re-expanded" : "shrunk"}]
    start_server [list tags {"cuckoo filter rordb"} overrides $opts] {
        start_server [list overrides $slave_opts] {
            set master [srv -1 client]
            set slave [srv 0 client]
            test "cuckoo filter rordb: master $what, $policy cap $cap, slave shrink $slave_shrink, slave keeps shrinking" {
                cuckoo_make_cold $master cf_ss_ 0 1
                set initial [cuckoo_used_memory $master]
                cuckoo_make_cold $master cf_ss_ 1 3000
                set full [cuckoo_used_memory $master]
                cuckoo_del_except $master cf_ss_ 0 3000 10
                assert_equal 300 [$master dbsize]
                assert_equal 300 [cuckoo_tags $master]

                cuckoo_enable_shrink $master
                set shrunk [cuckoo_wait_memory_settled $master $full]
                $master config set swap-cuckoo-filter-shrink-enabled no
                assert {$shrunk > $initial && $shrunk < $full}
                set n 300
                if {$reexpand} {
                    cuckoo_make_cold $master cf_rx_ 0 3000
                    set n 3300
                    assert {[cuckoo_used_memory $master] > $shrunk}
                }
                assert_equal $n [cuckoo_tags $master]
                set master_mem [cuckoo_used_memory $master]

                cuckoo_sync_rordb $slave
                assert_equal yes [cuckoo_enabled $slave]
                assert_equal $n [cuckoo_tags $slave]
                if {$slave_shrink eq "no"} {
                    assert_equal $master_mem [cuckoo_used_memory $slave]
                } else {
                    assert {[cuckoo_used_memory $slave] <= $master_mem}
                }

                cuckoo_del_except $master cf_ss_ 0 3000 200
                if {$reexpand} {cuckoo_del_except $master cf_rx_ 0 3000 0}
                wait_for_condition 100 50 {
                    [$slave dbsize] == 15 && [cuckoo_tags $slave] == 15
                } else {
                    fail "deletes were not applied on slave: dbsize [$slave dbsize], tags [cuckoo_tags $slave]"
                }
                if {$slave_shrink eq "no"} {cuckoo_enable_shrink $slave}
                wait_for_condition 100 50 {
                    [cuckoo_used_memory $slave] == $initial
                } else {
                    fail "slave shrink stalled at [cuckoo_used_memory $slave] bytes"
                }
                assert_equal 15 [cuckoo_tags $slave]
                cuckoo_assert_readable $slave cf_ss_ 0 3000 200
                assert_equal 0 [cuckoo_tags $slave]
                $slave slaveof no one
            }
        }
    }
}

foreach {policy cap} {geometric 4096 capped 256} {
    foreach slave_shrink {no yes} {
        foreach reexpand {0 1} {
            cuckoo_shrink_then_sync_case $cuckoo_base_overrides $policy $cap $slave_shrink $reexpand
        }
    }
}

proc cuckoo_sync_during_shrink_case {cuckoo_base_overrides slave_shrink} {
    set opts [concat $cuckoo_base_overrides {
        swap-cuckoo-filter-expansion-policy capped
        swap-cuckoo-filter-max-table-size 64mb
    }]
    set master_opts [concat $opts {hz 500}]
    set slave_opts [concat $opts [list swap-cuckoo-filter-shrink-enabled $slave_shrink \
        swap-cuckoo-filter-shrink-stable-checks 1 swap-cuckoo-filter-shrink-cpu-percent 25]]
    start_server [list tags {"cuckoo filter rordb"} overrides $master_opts] {
        start_server [list overrides $slave_opts] {
            set master [srv -1 client]
            set slave [srv 0 client]
            test "cuckoo filter rordb: full sync while master is shrinking, slave shrink $slave_shrink" {
                cuckoo_make_cold $master cf_mid_ 0 1
                set initial [cuckoo_used_memory $master]
                cuckoo_make_cold $master cf_mid_ 1 30000
                cuckoo_del_except $master cf_mid_ 0 30000 2000
                assert_equal 15 [$master dbsize]
                assert_equal 15 [cuckoo_tags $master]

                $master config set swap-cuckoo-filter-shrink-stable-checks 1
                $master config set swap-cuckoo-filter-shrink-cpu-percent 1
                $master config set swap-cuckoo-filter-shrink-enabled yes
                after 150
                if {[cuckoo_used_memory $master] == $initial} {
                    fail "shrink finished before the sync started, enlarge the data set"
                }

                cuckoo_sync_rordb $slave
                assert_equal yes [cuckoo_enabled $slave]
                assert_equal 15 [$slave dbsize]
                assert_equal 15 [cuckoo_tags $slave]

                wait_for_condition 100 100 {
                    [cuckoo_used_memory $master] == $initial
                } else {
                    fail "master shrink stalled at [cuckoo_used_memory $master] bytes after the sync"
                }

                if {$slave_shrink eq "no"} {cuckoo_enable_shrink $slave}
                wait_for_condition 100 50 {
                    [cuckoo_used_memory $slave] == $initial
                } else {
                    fail "slave shrink stalled at [cuckoo_used_memory $slave] bytes"
                }
                assert_equal 15 [cuckoo_tags $slave]
                cuckoo_assert_readable $slave cf_mid_ 0 30000 2000
                assert_equal 0 [cuckoo_tags $slave]
                $slave slaveof no one
            }
        }
    }
}

foreach slave_shrink {no yes} {
    cuckoo_sync_during_shrink_case $cuckoo_base_overrides $slave_shrink
}

foreach {master_policy slave_policy mode description} {
    geometric geometric overflow {master without filter does not cause false negatives on slave}
    geometric capped    overflow {geometric overflow disables the capped slave filter}
    capped    geometric manual   {disabling a populated capped filter disables the geometric slave filter}
    capped    capped    manual   {disabling a populated capped filter disables the capped slave filter}
    geometric capped    startup  {master starts without a filter and slave has an existing filter}
    capped    geometric both_off {both filters disabled preserve cold keys}
} {
    set master_opts [concat $cuckoo_base_overrides [list swap-cuckoo-filter-expansion-policy $master_policy]]
    set slave_opts [concat $cuckoo_base_overrides [list swap-cuckoo-filter-expansion-policy $slave_policy]]
    if {$mode in {startup both_off}} {
        lappend master_opts swap-cuckoo-filter-enabled no
    }
    if {$mode eq "both_off"} {
        lappend slave_opts swap-cuckoo-filter-enabled no
    }
    start_server [list tags {"cuckoo filter rordb"} overrides $master_opts] {
        start_server [list overrides $slave_opts] {
            set master [srv -1 client]
            set slave [srv 0 client]

            test "cuckoo filter rordb: $description" {
                assert_equal $master_policy [lindex [$master config get swap-cuckoo-filter-expansion-policy] 1]
                assert_equal $slave_policy [lindex [$slave config get swap-cuckoo-filter-expansion-policy] 1]
                assert_equal [expr {$mode eq "both_off" ? "no" : "yes"}] [cuckoo_enabled $slave]
                if {$mode eq "startup"} {
                    cuckoo_make_cold $slave stale_ 0 10
                    assert_equal 10 [cuckoo_tags $slave]
                }

                set n [expr {$mode eq "overflow" ? 6000 : 300}]
                if {$mode eq "overflow"} {assert_equal yes [cuckoo_enabled $master]}
                cuckoo_make_cold $master cf_nofilter_ 0 $n
                if {$mode eq "manual"} {
                    assert_equal $n [cuckoo_tags $master]
                    $master config set swap-cuckoo-filter-enabled no
                }
                assert_equal no [cuckoo_enabled $master]
                assert_equal {} [cuckoo_tags $master]

                cuckoo_sync_rordb $slave
                assert_equal no [cuckoo_enabled $slave]
                assert_equal {} [cuckoo_tags $slave]
                assert_equal $n [$slave dbsize]
                assert_equal {} [$slave get stale_0]
                # A subsequent eviction must not create a partial filter.
                assert_equal val0 [$slave get cf_nofilter_0]
                cuckoo_evict_one $slave cf_nofilter_0
                assert_equal {} [cuckoo_tags $slave]
                cuckoo_assert_readable $slave cf_nofilter_ 0 $n
                $slave slaveof no one
            }
        }
    }
}

foreach {cold_db description} {
    none {hot keys alone leave the slave filter enabled}
    0    {mixed hot and cold keys without a filter disable the slave filter}
    1    {missing filter in DB1 disables the slave filter even when DB0 is hot}
} {
    start_server [list tags {"cuckoo filter rordb"} overrides [concat $cuckoo_base_overrides {swap-cuckoo-filter-enabled no}]] {
        start_server [list overrides $cuckoo_base_overrides] {
            set master [srv -1 client]
            set slave [srv 0 client]
            test "cuckoo filter rordb: $description" {
                $master set hot value
                if {$cold_db ne "none"} {
                    $master select $cold_db
                    $master set cold value1
                    cuckoo_evict_one $master cold
                    $master select 0
                }
                cuckoo_sync_rordb $slave
                assert_equal value [$slave get hot]
                if {$cold_db eq "none"} {
                    assert_equal yes [cuckoo_enabled $slave]
                    cuckoo_evict_one $slave hot
                    assert_equal 1 [cuckoo_tags $slave]
                    assert_equal value [$slave get hot]
                } else {
                    assert_equal no [cuckoo_enabled $slave]
                    $slave select $cold_db
                    assert_equal value1 [$slave get cold]
                    $slave select 0
                }
                $slave slaveof no one
            }
        }
    }
}

foreach {master_bits slave_bits} {8 16 16 8} {
    set opts [list swap-debug-evict-keys 0 swap-cuckoo-filter-expansion-policy geometric]
    set master_opts [concat $opts [list swap-cuckoo-filter-bit-per-key $master_bits \
        swap-cuckoo-filter-estimated-keys 256]]
    set slave_opts [concat $opts [list swap-cuckoo-filter-bit-per-key $slave_bits \
        swap-cuckoo-filter-estimated-keys 64 swap-cuckoo-filter-shrink-enabled no]]
    start_server [list tags {"cuckoo filter rordb"} overrides $master_opts] {
        start_server [list overrides $slave_opts] {
            set master [srv -1 client]
            set slave [srv 0 client]
            test "cuckoo filter rordb: bit-per-key $master_bits master rejected by bit-per-key $slave_bits slave" {
                cuckoo_make_cold $master cf_bits_ 0 300
                assert_equal 300 [cuckoo_tags $master]
                cuckoo_expect_load_failure $slave
                cuckoo_assert_readable $master cf_bits_ 0 300
            }
        }
    }
}

start_server [list tags {"cuckoo filter rordb"} overrides $cuckoo_base_overrides] {
    start_server [list overrides [concat $cuckoo_base_overrides {swap-cuckoo-filter-enabled no}]] {
        set master [srv -1 client]
        set slave [srv 0 client]
        test {cuckoo filter rordb: disabled slave rejects an incoming filter} {
            cuckoo_make_cold $master cf_reject_ 0 30
            assert_equal 30 [cuckoo_tags $master]
            assert_equal no [cuckoo_enabled $slave]
            cuckoo_expect_load_failure $slave
            assert {[count_log_message 0 "loading cuckoo filter while it is disabled"] > 0}
            cuckoo_assert_readable $master cf_reject_ 0 30
        }
    }
}
