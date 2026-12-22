package com.pankaj.koredb

import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.activity.enableEdgeToEdge
import com.pankaj.koredb.sample.ui.KoreShowcaseApp
import com.pankaj.koredb.ui.theme.KoreDBTheme

class MainActivity : ComponentActivity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        enableEdgeToEdge()
        setContent {
            KoreDBTheme {
                KoreShowcaseApp()
            }
        }
    }
}
